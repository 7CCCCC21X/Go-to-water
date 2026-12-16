//! Predict.fun 下单通道（实盘）。
//!
//! 全部接口已对照官方文档 dev.predict.fun（2026-12-05）核对：
//! - 鉴权：每个主网请求带 `x-api-key`；钱包相关请求带 `Authorization: Bearer <jwt>`。
//!   JWT：`GET /v1/auth/message` → EIP-191 签名 → `POST /v1/auth`（`data.token`），**有效期 24 小时**
//! - 下单 `POST /v1/orders`：`{ data: { order: {...签名订单, hash}, pricePerShare, strategy: "LIMIT",
//!   isPostOnly, selfTradePrevention } }`，201 返回 `data.orderId` / `data.orderHash`。
//!   **201 不是终态**：余额/授权检查在返回之后才做，失败的单会被取消；post-only 单会立即成交时也会被取消
//! - 撤单 `POST /v1/orders/remove`（`{data:{ids}}`）或 `/v1/orders/remove-by-hash`（`{data:{hashes}}`），
//!   每次最多 100 个；响应分 `removed` / `noop`（已成交/已撤）/ `rejected`（还在 removal lock 里）。
//!   **请求里只要有一个 id/hash 不属于当前钱包（包括不存在的），整批 401、什么都不撤**
//! - 查单 `GET /v1/orders?status=OPEN&first=&after=`、`GET /v1/orders/{hash}`：
//!   `status`（OPEN/FILLED/CANCELLED/EXPIRED/INVALIDATED）、`amount`、`amountFilled`（wei，链上结算后增长）
//! - 规则：买单价值 ≥ 1 USDT；限价卖单 ≥ 1 股；过期时间 ≥ 2 分钟后；签名的 feeRateBps ≥ 市场 feeRateBps；
//!   挂单方（maker）不收手续费
//! - 限流：`/v1/orders*`、orderbook 500 次/分钟，下单/撤单另有 40 次/秒；看 `RateLimit-Remaining` /
//!   `RateLimit-Reset`（没有 Retry-After）
//! - EIP-712 域、订单结构、金额算法、合约地址：来自官方 SDK（npm 1.3.8 / PyPI 0.0.22），
//!   签名与 Python eth-account 逐字节一致（见测试）
//!
//! 成交检测：以交易所的 per-order `amountFilled` 为准（每笔成交都能对应到具体订单 hash）；
//! 链上 ERC-1155 余额只做核对守卫（固定区块读取、严格解析），连续对不上就熔断该市场。

use super::{ExecReport, VenueCommand};
use crate::config::{BookOutcome, MarketConfig, PredictConfig};
use crate::engine::Event;
use crate::feeds::normalize_name;
use crate::pricing::book::L2Book;
use crate::risk::Execution;
use crate::types::MarketId;
use anyhow::{Context, Result, anyhow, bail};
use chrono::{DateTime, Duration, Utc};
use k256::ecdsa::{RecoveryId, Signature, SigningKey, VerifyingKey};
use serde_json::{Value, json};
use sha3::{Digest, Keccak256};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex};
use tokio::sync::{Semaphore, mpsc};
use tracing::{debug, error, info, warn};
use zeroize::Zeroize;

pub const WEI: u128 = 1_000_000_000_000_000_000;
pub const PROTOCOL_NAME: &str = "predict.fun CTF Exchange";
pub const PROTOCOL_VERSION: &str = "1";
const ORDER_TYPE: &str = "Order(uint256 salt,address maker,address signer,address taker,uint256 tokenId,uint256 makerAmount,uint256 takerAmount,uint256 expiration,uint256 nonce,uint256 feeRateBps,uint8 side,uint8 signatureType)";
const DOMAIN_TYPE: &str =
    "EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)";
/// SDK：数量低于 1e16 wei（0.01 股）会被拒。
pub const MIN_QTY_WEI: u128 = 10_000_000_000_000_000;
/// 官方：每次撤单请求最多 100 个。
const REMOVE_BATCH: usize = 100;

// ───────────────────────── 以太坊基础工具 ─────────────────────────

pub fn keccak(data: &[u8]) -> [u8; 32] {
    Keccak256::digest(data).into()
}

pub type Address = [u8; 20];

pub fn parse_address(s: &str) -> Result<Address> {
    let h = s.strip_prefix("0x").unwrap_or(s);
    let v = hex::decode(h).with_context(|| format!("地址不是十六进制: {s}"))?;
    v.try_into()
        .map_err(|_| anyhow!("地址长度不是 20 字节: {s}"))
}

pub fn address_hex(a: &Address) -> String {
    format!("0x{}", hex::encode(a))
}

/// 十进制字符串 → 32 字节大端 uint256（token id 可能超过 u128）。
pub fn u256_from_dec(s: &str) -> Result<[u8; 32]> {
    let s = s.trim();
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        bail!("不是十进制整数: {s}");
    }
    let mut out = [0u8; 32];
    for b in s.bytes() {
        let mut carry = (b - b'0') as u32;
        for byte in out.iter_mut().rev() {
            let v = (*byte as u32) * 10 + carry;
            *byte = (v & 0xff) as u8;
            carry = v >> 8;
        }
        if carry != 0 {
            bail!("超过 uint256 范围: {s}");
        }
    }
    Ok(out)
}

pub fn u256_from_u128(v: u128) -> [u8; 32] {
    let mut out = [0u8; 32];
    out[16..].copy_from_slice(&v.to_be_bytes());
    out
}

fn addr_word(a: &Address) -> [u8; 32] {
    let mut out = [0u8; 32];
    out[12..].copy_from_slice(a);
    out
}

/// 读私钥环境变量的结果。不能用 `?` 直接带上 `VarError`：值不是 UTF-8 时，它的错误信息里就是
/// 私钥原文，会被打进日志。
fn env_secret(var: &str, r: Result<String, std::env::VarError>) -> Result<String> {
    match r {
        Ok(k) => Ok(k),
        Err(std::env::VarError::NotPresent) => bail!("环境变量 {var} 未设置（私钥）"),
        Err(std::env::VarError::NotUnicode(raw)) => {
            raw.into_encoded_bytes().zeroize();
            bail!("环境变量 {var}（私钥）不是有效的文本，应为 64 位十六进制")
        }
    }
}

pub struct Wallet {
    key: SigningKey,
    pub address: Address,
}

impl Wallet {
    pub fn from_hex(private_key: &str) -> Result<Self> {
        let h = private_key
            .trim()
            .strip_prefix("0x")
            .unwrap_or(private_key.trim());
        // 不带上底层错误：它会写出非法字符和它的位置（私钥的一部分）
        let mut bytes = hex::decode(h).map_err(|_| anyhow!("私钥不是十六进制"))?;
        let key = SigningKey::from_slice(&bytes).map_err(|_| anyhow!("私钥非法"));
        bytes.zeroize();
        let key = key?;
        let address = address_of(key.verifying_key());
        Ok(Self { key, address })
    }

    /// 从环境变量读私钥，读完立即清零字符串。
    pub fn from_env(var: &str) -> Result<Self> {
        let mut key = env_secret(var, std::env::var(var))?;
        let w = Self::from_hex(&key);
        key.zeroize();
        w
    }

    /// 对 32 字节摘要签名，返回 65 字节 r‖s‖v（v = 27/28）。
    pub fn sign_digest(&self, digest: &[u8; 32]) -> Result<[u8; 65]> {
        let (sig, recid): (Signature, RecoveryId) = self
            .key
            .sign_prehash_recoverable(digest)
            .map_err(|e| anyhow!("签名失败: {e}"))?;
        let mut out = [0u8; 65];
        out[..64].copy_from_slice(&sig.to_bytes());
        out[64] = 27 + recid.to_byte();
        Ok(out)
    }

    /// EIP-191 personal_sign（用于登录换 JWT）。
    pub fn personal_sign(&self, message: &str) -> Result<[u8; 65]> {
        self.sign_digest(&eip191_hash(message.as_bytes()))
    }
}

pub fn address_of(vk: &VerifyingKey) -> Address {
    let point = vk.to_encoded_point(false);
    let hash = keccak(&point.as_bytes()[1..]);
    hash[12..].try_into().expect("20 字节")
}

pub fn eip191_hash(message: &[u8]) -> [u8; 32] {
    let mut data = format!("\x19Ethereum Signed Message:\n{}", message.len()).into_bytes();
    data.extend_from_slice(message);
    keccak(&data)
}

/// 从签名和摘要恢复地址（测试 / 自检用）。
pub fn recover(digest: &[u8; 32], sig: &[u8; 65]) -> Result<Address> {
    let signature = Signature::from_slice(&sig[..64]).map_err(|e| anyhow!("{e}"))?;
    let recid = RecoveryId::from_byte(sig[64].wrapping_sub(27)).ok_or_else(|| anyhow!("v 非法"))?;
    let vk = VerifyingKey::recover_from_prehash(digest, &signature, recid)
        .map_err(|e| anyhow!("{e}"))?;
    Ok(address_of(&vk))
}

// ───────────────────────── 合约地址（SDK Constants）─────────────────────────

#[derive(Debug, Clone, Copy)]
pub struct Contracts {
    pub ctf_exchange: &'static str,
    pub neg_risk_ctf_exchange: &'static str,
    pub yield_bearing_ctf_exchange: &'static str,
    pub yield_bearing_neg_risk_ctf_exchange: &'static str,
    pub conditional_tokens: &'static str,
    pub neg_risk_conditional_tokens: &'static str,
    pub yield_bearing_conditional_tokens: &'static str,
    pub yield_bearing_neg_risk_conditional_tokens: &'static str,
    pub usdt: &'static str,
}

pub fn contracts(chain_id: u64) -> Option<Contracts> {
    match chain_id {
        56 => Some(Contracts {
            ctf_exchange: "0x8BC070BEdAB741406F4B1Eb65A72bee27894B689",
            neg_risk_ctf_exchange: "0x365fb81bd4A24D6303cd2F19c349dE6894D8d58A",
            yield_bearing_ctf_exchange: "0x6bEb5a40C032AFc305961162d8204CDA16DECFa5",
            yield_bearing_neg_risk_ctf_exchange: "0x8A289d458f5a134bA40015085A8F50Ffb681B41d",
            conditional_tokens: "0x22DA1810B194ca018378464a58f6Ac2B10C9d244",
            neg_risk_conditional_tokens: "0x22DA1810B194ca018378464a58f6Ac2B10C9d244",
            yield_bearing_conditional_tokens: "0x9400F8Ad57e9e0F352345935d6D3175975eb1d9F",
            yield_bearing_neg_risk_conditional_tokens: "0xF64b0b318AAf83BD9071110af24D24445719A07F",
            usdt: "0x55d398326f99059fF775485246999027B3197955",
        }),
        97 => Some(Contracts {
            ctf_exchange: "0x2A6413639BD3d73a20ed8C95F634Ce198ABbd2d7",
            neg_risk_ctf_exchange: "0xd690b2bd441bE36431F6F6639D7Ad351e7B29680",
            yield_bearing_ctf_exchange: "0x8a6B4Fa700A1e310b106E7a48bAFa29111f66e89",
            yield_bearing_neg_risk_ctf_exchange: "0x95D5113bc50eD201e319101bbca3e0E250662fCC",
            conditional_tokens: "0x2827AAef52D71910E8FBad2FfeBC1B6C2DA37743",
            neg_risk_conditional_tokens: "0x2827AAef52D71910E8FBad2FfeBC1B6C2DA37743",
            yield_bearing_conditional_tokens: "0x38BF1cbD66d174bb5F3037d7068E708861D68D7f",
            yield_bearing_neg_risk_conditional_tokens: "0x26e865CbaAe99b62fbF9D18B55c25B5E079A93D5",
            usdt: "0xB32171ecD878607FFc4F8FC0bCcE6852BB3149E0",
        }),
        _ => None,
    }
}

impl Contracts {
    pub fn exchange(&self, neg_risk: bool, yield_bearing: bool) -> &'static str {
        match (neg_risk, yield_bearing) {
            (true, true) => self.yield_bearing_neg_risk_ctf_exchange,
            (true, false) => self.neg_risk_ctf_exchange,
            (false, true) => self.yield_bearing_ctf_exchange,
            (false, false) => self.ctf_exchange,
        }
    }

    pub fn conditional_tokens(&self, neg_risk: bool, yield_bearing: bool) -> &'static str {
        match (neg_risk, yield_bearing) {
            (true, true) => self.yield_bearing_neg_risk_conditional_tokens,
            (true, false) => self.neg_risk_conditional_tokens,
            (false, true) => self.yield_bearing_conditional_tokens,
            (false, false) => self.conditional_tokens,
        }
    }
}

// ───────────────────────── 金额与订单 ─────────────────────────

/// SDK `retain_significant_digits`：保留前 n 位有效数字，其余截断（向零）。
pub fn retain_significant_digits(num: u128, digits: u32) -> u128 {
    if num == 0 {
        return 0;
    }
    let magnitude = num.to_string().len() as u32;
    if magnitude <= digits {
        return num;
    }
    let divisor = 10u128.pow(magnitude - digits);
    (num / divisor) * divisor
}

/// tick 的精确 wei 值：找到 tick 的十进制位数，用整数算（`0.07 × 1e18` 的浮点结果会差几十 wei）。
pub fn tick_wei(tick: f64) -> Result<u128> {
    if !(tick > 0.0 && tick < 1.0) {
        bail!("tick 越界: {tick}");
    }
    for d in 0..=12u32 {
        let scaled = tick * 10f64.powi(d as i32);
        let units = scaled.round();
        if units >= 1.0 && (scaled - units).abs() < 1e-9 * scaled.max(1.0) {
            return Ok(units as u128 * 10u128.pow(18 - d));
        }
    }
    bail!("tick {tick} 的小数位太多（最多 12 位）")
}

/// A 计价的报价（已在 tick 网格上）→ token 价格的 wei。按 tick 网格取整，全程整数，没有浮点误差。
pub fn price_to_wei(price: f64, tick: f64) -> Result<u128> {
    if !(price > 0.0 && price < 1.0) {
        bail!("价格越界: {price}");
    }
    let ticks = (price / tick).round() as u128;
    Ok(ticks * tick_wei(tick)?)
}

/// 股数 → wei，向下取到 0.01 股。
pub fn shares_to_wei(shares: f64) -> u128 {
    ((shares * 100.0 + 1e-9).floor().max(0.0) as u128) * (WEI / 100)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LimitAmounts {
    pub price_per_share: u128,
    pub quantity: u128,
    pub maker_amount: u128,
    pub taker_amount: u128,
}

/// floor(a × b / 1e18)，不会在中间结果溢出 u128（price × qty 在约 720 股以上就会超过 u128）。
/// 结果与大整数计算完全一致：a × b / W = a × ⌊b / W⌋ + ⌊a × (b mod W) / W⌋。
pub fn mul_div_wei(a: u128, b: u128) -> Option<u128> {
    let hi = a.checked_mul(b / WEI)?;
    let lo = a.checked_mul(b % WEI)? / WEI;
    hi.checked_add(lo)
}

/// 与 SDK `getLimitOrderAmounts` 一致。`is_buy` 指 token 层面的买卖。
pub fn limit_amounts(is_buy: bool, price_wei: u128, qty_wei: u128) -> Result<LimitAmounts> {
    if price_wei == 0 {
        bail!("pricePerShareWei 必须大于 0");
    }
    if qty_wei < MIN_QTY_WEI {
        bail!("数量低于 0.01 股");
    }
    let price = retain_significant_digits(price_wei, 3);
    let qty = retain_significant_digits(qty_wei, 5);
    let notional = mul_div_wei(price, qty).ok_or_else(|| anyhow!("金额溢出"))?;
    Ok(if is_buy {
        LimitAmounts {
            price_per_share: price,
            quantity: qty,
            maker_amount: notional,
            taker_amount: qty,
        }
    } else {
        LimitAmounts {
            price_per_share: price,
            quantity: qty,
            maker_amount: qty,
            taker_amount: notional,
        }
    })
}

#[derive(Debug, Clone, PartialEq)]
pub struct OrderData {
    pub salt: u64,
    pub maker: Address,
    pub signer: Address,
    pub taker: Address,
    pub token_id: String,
    pub maker_amount: u128,
    pub taker_amount: u128,
    pub expiration: u64,
    pub nonce: u64,
    pub fee_rate_bps: u32,
    /// 0 = BUY, 1 = SELL
    pub side: u8,
    /// 0 = EOA
    pub signature_type: u8,
}

pub fn domain_separator(chain_id: u64, verifying_contract: &Address) -> [u8; 32] {
    let mut data = Vec::with_capacity(5 * 32);
    data.extend_from_slice(&keccak(DOMAIN_TYPE.as_bytes()));
    data.extend_from_slice(&keccak(PROTOCOL_NAME.as_bytes()));
    data.extend_from_slice(&keccak(PROTOCOL_VERSION.as_bytes()));
    data.extend_from_slice(&u256_from_u128(chain_id as u128));
    data.extend_from_slice(&addr_word(verifying_contract));
    keccak(&data)
}

pub fn order_struct_hash(o: &OrderData) -> Result<[u8; 32]> {
    let mut data = Vec::with_capacity(13 * 32);
    data.extend_from_slice(&keccak(ORDER_TYPE.as_bytes()));
    data.extend_from_slice(&u256_from_u128(o.salt as u128));
    data.extend_from_slice(&addr_word(&o.maker));
    data.extend_from_slice(&addr_word(&o.signer));
    data.extend_from_slice(&addr_word(&o.taker));
    data.extend_from_slice(&u256_from_dec(&o.token_id)?);
    data.extend_from_slice(&u256_from_u128(o.maker_amount));
    data.extend_from_slice(&u256_from_u128(o.taker_amount));
    data.extend_from_slice(&u256_from_u128(o.expiration as u128));
    data.extend_from_slice(&u256_from_u128(o.nonce as u128));
    data.extend_from_slice(&u256_from_u128(o.fee_rate_bps as u128));
    data.extend_from_slice(&u256_from_u128(o.side as u128));
    data.extend_from_slice(&u256_from_u128(o.signature_type as u128));
    Ok(keccak(&data))
}

/// EIP-712 摘要 = keccak(0x1901 ‖ domainSeparator ‖ structHash)，即 SDK 的订单 hash。
pub fn order_digest(
    chain_id: u64,
    verifying_contract: &Address,
    o: &OrderData,
) -> Result<[u8; 32]> {
    let mut data = Vec::with_capacity(66);
    data.extend_from_slice(&[0x19, 0x01]);
    data.extend_from_slice(&domain_separator(chain_id, verifying_contract));
    data.extend_from_slice(&order_struct_hash(o)?);
    Ok(keccak(&data))
}

/// 下单请求里订单旁边的选项。
#[derive(Debug, Clone, PartialEq)]
pub struct BodyOptions {
    pub post_only: bool,
    /// CANCEL_TAKER / CANCEL_MAKER / CANCEL_BOTH；None 不设置
    pub self_trade_prevention: Option<String>,
}

impl BodyOptions {
    pub fn from_config(cfg: &PredictConfig) -> Self {
        Self {
            post_only: cfg.post_only,
            self_trade_prevention: (!cfg.self_trade_prevention.is_empty())
                .then(|| cfg.self_trade_prevention.clone()),
        }
    }
}

/// 签名并生成下单请求体（uint256 字段用十进制字符串，side/signatureType 用数字，与官方文档一致）。
pub fn signed_order_body(
    wallet: &Wallet,
    chain_id: u64,
    verifying_contract: &Address,
    o: &OrderData,
    price_per_share: u128,
    opts: &BodyOptions,
) -> Result<(Value, String)> {
    let digest = order_digest(chain_id, verifying_contract, o)?;
    let sig = wallet.sign_digest(&digest)?;
    let hash = format!("0x{}", hex::encode(digest));
    let mut data = json!({
        "order": {
            "salt": o.salt.to_string(),
            "maker": address_hex(&o.maker),
            "signer": address_hex(&o.signer),
            "taker": address_hex(&o.taker),
            "tokenId": o.token_id,
            "makerAmount": o.maker_amount.to_string(),
            "takerAmount": o.taker_amount.to_string(),
            "expiration": o.expiration.to_string(),
            "nonce": o.nonce.to_string(),
            "feeRateBps": o.fee_rate_bps.to_string(),
            "side": o.side,
            "signatureType": o.signature_type,
            "signature": format!("0x{}", hex::encode(sig)),
            "hash": hash,
        },
        "pricePerShare": price_per_share.to_string(),
        "strategy": "LIMIT",
    });
    if opts.post_only {
        data["isPostOnly"] = json!(true);
    }
    if let Some(stp) = &opts.self_trade_prevention {
        data["selfTradePrevention"] = json!(stp);
    }
    Ok((json!({ "data": data }), hash))
}

/// 打印用：把签名打码。签名后的订单在过期前任何人都能拿去成交，不能出现在日志里。
pub fn redact_body(body: &Value) -> Value {
    let mut b = body.clone();
    if let Some(sig) = b.pointer_mut("/data/order/signature")
        && let Some(s) = sig.as_str()
    {
        *sig = json!(format!("{}…<已打码>", &s[..s.len().min(10)]));
    }
    b
}

/// salt：官方要求小于 2^63（SDK 用小于 2^31 的随机数）。用系统随机数，取 53 位：
/// 即使服务端把它当成 JavaScript 数字解析也不会丢精度（丢了签名就对不上）。
pub fn new_salt() -> u64 {
    match getrandom::u64() {
        Ok(v) => v >> 11,
        // 系统随机数不可用的极端情况：退回时间 + 计数器（同进程内仍唯一）
        Err(_) => {
            static C: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
            let n = C.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            ((Utc::now().timestamp_nanos_opt().unwrap_or(0) as u64) ^ (n << 32)) >> 11
        }
    }
}

// ───────────────────────── 链上读取 ─────────────────────────

/// ERC-1155 `balanceOf(address,uint256)` 的 calldata。
pub fn balance_of_calldata(owner: &Address, token_id: &str) -> Result<String> {
    let selector = &keccak(b"balanceOf(address,uint256)")[..4];
    let mut data = selector.to_vec();
    data.extend_from_slice(&addr_word(owner));
    data.extend_from_slice(&u256_from_dec(token_id)?);
    Ok(format!("0x{}", hex::encode(data)))
}

/// ERC-20 `balanceOf(address)` 的 calldata。
pub fn erc20_balance_calldata(owner: &Address) -> String {
    let selector = &keccak(b"balanceOf(address)")[..4];
    let mut data = selector.to_vec();
    data.extend_from_slice(&addr_word(owner));
    format!("0x{}", hex::encode(data))
}

/// ERC-20 `allowance(owner, spender)` 的调用数据。
pub fn erc20_allowance_calldata(owner: &Address, spender: &Address) -> String {
    let selector = &keccak(b"allowance(address,address)")[..4];
    let mut data = selector.to_vec();
    data.extend_from_slice(&addr_word(owner));
    data.extend_from_slice(&addr_word(spender));
    format!("0x{}", hex::encode(data))
}

/// 同 [`parse_uint_result`]，但超出 u128 的按 u128::MAX 算（授权额度常设成 2^256 − 1，“无限”）。
pub fn parse_uint_result_saturating(v: &Value) -> Result<u128> {
    match parse_uint_result(v) {
        Err(e) if e.to_string().contains("超出 u128") => Ok(u128::MAX),
        other => other,
    }
}

/// 严格解析 eth_call 返回的 uint256：必须是 32 字节的十六进制，缺失/空/null 一律报错
/// （以前把缺失当成 0，一次异常响应就会“造”出一笔卖出成交）。
pub fn parse_uint_result(v: &Value) -> Result<u128> {
    // JSON-RPC 允许带 `"error": null`：只有非 null 才是错误
    if let Some(err) = v.get("error").filter(|e| !e.is_null()) {
        bail!("eth_call 出错: {err}");
    }
    let s = v
        .get("result")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("eth_call 响应缺少 result: {v}"))?;
    let h = s
        .strip_prefix("0x")
        .ok_or_else(|| anyhow!("result 不是十六进制: {s}"))?;
    if h.len() != 64 {
        bail!("result 长度不是 32 字节: {s}");
    }
    let h = h.trim_start_matches('0');
    if h.len() > 32 {
        bail!("余额超出 u128: {s}");
    }
    if h.is_empty() {
        return Ok(0);
    }
    Ok(u128::from_str_radix(h, 16)?)
}

pub fn parse_block_number(v: &Value) -> Result<u64> {
    let s = v
        .get("result")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("eth_blockNumber 响应缺少 result"))?;
    Ok(u64::from_str_radix(s.trim_start_matches("0x"), 16)?)
}

// ───────────────────────── REST 客户端 ─────────────────────────

#[derive(Debug, Clone, PartialEq)]
pub enum RestError {
    /// 交易所给出了明确的错误（`error` 为官方错误码，如 create_order_fee_rate_too_low）
    Status {
        status: u16,
        code: String,
        message: String,
    },
    /// 网络错误/超时：请求可能已经被处理
    Transport(String),
    /// 200 但响应不是预期的 JSON（例如 CDN 返回的 HTML）
    Parse(String),
}

impl std::fmt::Display for RestError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RestError::Status {
                status,
                code,
                message,
            } => write!(f, "{code} (HTTP {status}): {message}"),
            RestError::Transport(e) => write!(f, "网络错误: {e}"),
            RestError::Parse(e) => write!(f, "响应解析失败: {e}"),
        }
    }
}

impl RestError {
    pub fn status(&self) -> Option<u16> {
        match self {
            RestError::Status { status, .. } => Some(*status),
            _ => None,
        }
    }

    pub fn code(&self) -> &str {
        match self {
            RestError::Status { code, .. } => code,
            RestError::Transport(_) => "transport",
            RestError::Parse(_) => "parse",
        }
    }

    /// 下单请求失败时，交易所是否可能已经接单（超时、断线、5xx、响应解析失败）。
    pub fn outcome_unknown(&self) -> bool {
        match self {
            RestError::Transport(_) | RestError::Parse(_) => true,
            RestError::Status { status, code, .. } => {
                *status >= 500 || *status == 408 || code == "create_order_duplicate_order"
            }
        }
    }
}

pub fn parse_error(status: u16, text: &str) -> RestError {
    let v: Value = serde_json::from_str(text).unwrap_or(Value::Null);
    let code = v
        .get("error")
        .and_then(Value::as_str)
        .map(String::from)
        .unwrap_or_else(|| format!("http_{status}"));
    let message = v
        .get("message")
        .and_then(Value::as_str)
        .map(String::from)
        .unwrap_or_else(|| text.chars().take(200).collect());
    RestError::Status {
        status,
        code,
        message,
    }
}

fn num(v: &Value) -> Option<f64> {
    match v {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.parse().ok(),
        _ => None,
    }
}

fn as_string(v: &Value) -> Option<String> {
    match v {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

fn wei(v: Option<&Value>) -> Option<u128> {
    v.and_then(as_string).and_then(|s| s.parse::<u128>().ok())
}

/// 解析订单簿：`data.bids` / `data.asks` 为 `[[price, size], ...]`，`data.updateTimestampMs` 为服务端时间。
/// 缺 `bids` / `asks` 数组（网关异常的 200）是错误：绝不能当成“新鲜的空盘口”——那会让防吃单检查失效。
/// 时间戳不晚于本地时间：一个未来时间戳会让之后所有正常盘口都被当成“旧数据”丢掉。
pub fn parse_orderbook(v: &Value, now: DateTime<Utc>) -> Result<L2Book, RestError> {
    let root = v.get("data").unwrap_or(v);
    let levels = |name: &str| -> Result<Vec<(f64, f64)>, RestError> {
        let Some(Value::Array(items)) = root.get(name) else {
            return Err(RestError::Parse(format!("盘口响应里没有 {name} 数组")));
        };
        Ok(items
            .iter()
            .filter_map(|it| match it {
                Value::Array(pair) if pair.len() >= 2 => Some((num(&pair[0])?, num(&pair[1])?)),
                _ => None,
            })
            .filter(|(p, s)| p.is_finite() && s.is_finite() && *s > 0.0)
            .collect())
    };
    let (bids, asks) = (levels("bids")?, levels("asks")?);
    let ts = match root
        .get("updateTimestampMs")
        .and_then(Value::as_i64)
        .and_then(DateTime::from_timestamp_millis)
    {
        Some(t) if t > now + Duration::seconds(60) => {
            warn!(ts = %t, "Predict 盘口时间戳在未来，改用本地时间");
            now
        }
        Some(t) => t.min(now),
        None => now,
    };
    let mut book = L2Book::new();
    book.replace(bids, asks, ts);
    Ok(book)
}

#[derive(Debug, Clone, PartialEq)]
pub struct CreateResult {
    pub order_id: String,
    pub order_hash: String,
}

pub fn parse_create_result(v: &Value) -> Option<CreateResult> {
    let d = v.get("data")?;
    Some(CreateResult {
        order_id: d.get("orderId").and_then(as_string)?,
        order_hash: d.get("orderHash").and_then(as_string)?.to_lowercase(),
    })
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct RemoveResult {
    pub removed: Vec<String>,
    pub noop: Vec<String>,
    /// 还在 removal lock 里，暂时撤不掉（仍在簿上）
    pub rejected: Vec<String>,
    /// 401 二分定位出来的、不属于当前账户或已失效的 id（不是交易所返回的字段）
    pub invalid: Vec<String>,
}

impl RemoveResult {
    fn merge(&mut self, r: RemoveResult) {
        self.removed.extend(r.removed);
        self.noop.extend(r.noop);
        self.rejected.extend(r.rejected);
        self.invalid.extend(r.invalid);
    }
}

pub fn parse_remove_result(v: &Value) -> RemoveResult {
    let list = |k: &str| -> Vec<String> {
        v.get(k)
            .or_else(|| v.get("data").and_then(|d| d.get(k)))
            .and_then(Value::as_array)
            .map(|a| {
                a.iter()
                    .filter_map(as_string)
                    .map(|s| s.to_lowercase())
                    .collect()
            })
            .unwrap_or_default()
    };
    RemoveResult {
        removed: list("removed"),
        noop: list("noop"),
        rejected: list("rejected"),
        invalid: Vec::new(),
    }
}

/// 交易所里的一张订单（GET /v1/orders 的一行）。
#[derive(Debug, Clone, PartialEq)]
pub struct VenueOrder {
    pub id: String,
    pub hash: Option<String>,
    pub token_id: String,
    pub amount: u128,
    pub amount_filled: u128,
    pub status: String,
}

/// 自己的挂单拉取失败超过这么久：看不到成交、看不到被交易所取消的单，所有市场暂停报价。
const OPEN_ORDERS_STALE_SECS: i64 = 30;

/// 拉取自己挂单的健康状况。失败超过 [`OPEN_ORDERS_STALE_SECS`] 通知引擎暂停报价，恢复后再报。
/// 以前失败只记 debug 日志：看不到成交了，程序却照常挂单，日志和看板上什么都没有。
struct OpenOrdersHealth {
    last_ok: DateTime<Utc>,
    failures: u32,
    degraded: bool,
}

impl OpenOrdersHealth {
    fn new(now: DateTime<Utc>) -> Self {
        Self {
            last_ok: now,
            failures: 0,
            degraded: false,
        }
    }

    fn ok(&mut self, now: DateTime<Utc>, ev_tx: &mpsc::UnboundedSender<Event>) {
        self.last_ok = now;
        self.failures = 0;
        if self.degraded {
            self.degraded = false;
            info!("拉取自己的挂单恢复正常");
            let _ = ev_tx.send(Event::VenueHealth {
                healthy: true,
                reason: String::new(),
            });
        }
    }

    fn failed(
        &mut self,
        now: DateTime<Utc>,
        err: &dyn std::fmt::Display,
        ev_tx: &mpsc::UnboundedSender<Event>,
    ) {
        self.failures += 1;
        let down = (now - self.last_ok).num_seconds();
        if self.failures == 3 || self.failures.is_multiple_of(30) {
            warn!(failures = self.failures, "拉取自己的挂单连续失败：{err}");
        } else {
            debug!("拉取自己的挂单失败：{err}");
        }
        if !self.degraded && down >= OPEN_ORDERS_STALE_SECS {
            self.degraded = true;
            let _ = ev_tx.send(Event::VenueHealth {
                healthy: false,
                reason: format!(
                    "已经 {down} 秒拉不到自己的挂单（看不到成交和被交易所取消的单）：{err}"
                ),
            });
        }
    }
}

/// 后台轮询的失败记录：连续失败时提醒（第 3 次起 warn，之后每分钟最多一条），恢复时说一声。
/// 以前这些失败只记 debug 日志，默认级别下看不到。
#[derive(Default)]
struct PollHealth {
    failures: u32,
    warned_at: Option<DateTime<Utc>>,
}

impl PollHealth {
    fn ok(&mut self, what: &str) {
        if self.warned_at.is_some() {
            info!("{what}恢复正常");
        }
        self.failures = 0;
        self.warned_at = None;
    }

    fn failed(&mut self, what: &str, err: &dyn std::fmt::Display) {
        self.failures += 1;
        let now = Utc::now();
        if self.failures >= 3
            && self
                .warned_at
                .is_none_or(|t| now - t >= Duration::minutes(1))
        {
            self.warned_at = Some(now);
            warn!(failures = self.failures, "{what}连续失败：{err}");
        } else {
            debug!("{what}失败：{err}");
        }
    }
}

/// 这一轮读到的区块号能不能用：不比上一轮小（同一区块可以，节点还没出新块）。能用就记下来。
fn block_advanced(last: &mut Option<u64>, block: u64) -> bool {
    if last.is_some_and(|l| block < l) {
        return false;
    }
    *last = Some(block);
    true
}

/// 起一个后台任务；它 panic 了就熔断所有市场（看不到余额 / 成交 / 市场状态时不能继续报价）。
/// 以前任务悄悄死掉，程序照常挂单。正常结束（例如比赛已开始、不再拉盘口）不算。
fn spawn_watched<F>(name: &'static str, ev_tx: mpsc::UnboundedSender<Event>, fut: F)
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    tokio::spawn(async move {
        if let Err(e) = tokio::spawn(fut).await
            && e.is_panic()
        {
            let reason = format!("后台任务「{name}」异常退出（panic），请检查日志并重启程序");
            error!("{reason}");
            let _ = ev_tx.send(Event::Halt {
                market: None,
                reason,
                unknown_exposure: false,
            });
        }
    });
}

/// `GET /v1/orders/{hash}` 的 200 响应：必须带一个能解析的 `data` 订单。
pub fn parse_order_response(v: &Value) -> Result<VenueOrder, RestError> {
    v.get("data")
        .and_then(parse_venue_order)
        .ok_or_else(|| RestError::Parse("按 hash 查单：200 响应里没有可解析的 data".into()))
}

/// 登录后这么久之内的 401 不触发重新登录（见 `request`）。
const JWT_FRESH_SECS: i64 = 10;

/// 登录失败后这么久之内，为同一个失效 JWT 排队的请求直接一起失败，不再一个接一个地重新登录。
const AUTH_FAIL_SHARE_SECS: u64 = 5;

/// 最近一次登录失败：当时失效的 JWT（签发时间）、什么时候、错误信息。
#[derive(Default)]
struct AuthFailure(Option<(Option<DateTime<Utc>>, std::time::Instant, String)>);

/// 启动时撤掉遗留挂单后，等这么久再读链上持仓（撤单前已撮合的部分要结算）。
const STARTUP_SETTLE_SECS: u64 = 15;

/// 自己的挂单最多拉这么多页（每页 150）。
const OPEN_ORDER_PAGES: usize = 20;

/// 查询参数里的值做百分号编码（游标可能含 + / = 等字符）。
pub fn url_encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

pub fn parse_venue_order(v: &Value) -> Option<VenueOrder> {
    let o = v.get("order");
    Some(VenueOrder {
        id: v.get("id").and_then(as_string)?,
        hash: o
            .and_then(|o| o.get("hash"))
            .and_then(as_string)
            .map(|s| s.to_lowercase()),
        token_id: o
            .and_then(|o| o.get("tokenId"))
            .and_then(as_string)
            .unwrap_or_default(),
        amount: wei(v.get("amount")).unwrap_or(0),
        amount_filled: wei(v.get("amountFilled")).unwrap_or(0),
        status: v
            .get("status")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string(),
    })
}

#[derive(Debug, Default, Clone, Copy)]
struct RateState {
    remaining: Option<u32>,
    reset_at: Option<DateTime<Utc>>,
}

/// 限流窗口最多按这么久算（秒）。
const MAX_RATE_RESET_SECS: i64 = 120;

/// `RateLimit-Reset` → 窗口重置的时刻。文档写的是“距重置的秒数”；万一给的是 Unix 时间戳（有的
/// 网关这么写）就换算成相对秒数。都限制在 2 分钟以内：一个异常的值不能让下单停几十年。
fn reset_at_from(reset: i64, now: DateTime<Utc>) -> DateTime<Utc> {
    let secs = if reset > 1_000_000_000 {
        reset - now.timestamp()
    } else {
        reset
    };
    now + Duration::seconds(secs.clamp(0, MAX_RATE_RESET_SECS))
}

/// 限流按接口族分开记：交易所对下单、撤单 / 一般请求、读取用的是不同的桶，
/// 混在一起时，读接口的余量会让下单“让路”判断失真。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum RateFamily {
    Create,
    Cancel,
    Read,
    Other,
}

pub struct PredictRest {
    http: reqwest::Client,
    cfg: PredictConfig,
    /// 实际使用的 RPC（配置为空时按 chain_id 选）
    rpc_url: String,
    api_key: Option<String>,
    wallet: Option<Arc<Wallet>>,
    jwt: tokio::sync::RwLock<Option<(String, DateTime<Utc>)>>,
    auth_lock: tokio::sync::Mutex<AuthFailure>,
    rate: Mutex<HashMap<RateFamily, RateState>>,
}

impl PredictRest {
    pub fn new(cfg: PredictConfig, wallet: Option<Arc<Wallet>>) -> Result<Self> {
        let api_key = std::env::var(&cfg.api_key_env)
            .ok()
            .filter(|s| !s.is_empty());
        let rpc_url = cfg.effective_rpc_url()?;
        Ok(Self {
            rpc_url,
            http: crate::net::keyed_client()
                .timeout(std::time::Duration::from_secs(HTTP_TIMEOUT_SECS))
                .build()?,
            cfg,
            api_key,
            wallet,
            jwt: tokio::sync::RwLock::new(None),
            auth_lock: tokio::sync::Mutex::new(AuthFailure::default()),
            rate: Mutex::new(HashMap::new()),
        })
    }

    fn url(&self, path: &str) -> String {
        format!("{}{}", self.cfg.base_url.trim_end_matches('/'), path)
    }

    fn family(&self, method: &reqwest::Method, path: &str) -> RateFamily {
        let base = path.split('?').next().unwrap_or(path);
        if *method == reqwest::Method::GET {
            RateFamily::Read
        } else if base == self.cfg.create_order_path {
            RateFamily::Create
        } else if base == self.cfg.cancel_orders_path || base == self.cfg.cancel_by_hash_path {
            RateFamily::Cancel
        } else {
            RateFamily::Other
        }
    }

    fn note_rate_limit(&self, family: RateFamily, headers: &reqwest::header::HeaderMap) {
        let get = |k: &str| {
            headers
                .get(k)
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.trim().parse::<u32>().ok())
        };
        let mut map = self.rate.lock().unwrap_or_else(|e| e.into_inner());
        let r = map.entry(family).or_default();
        if let Some(rem) = get("ratelimit-remaining") {
            r.remaining = Some(rem);
        }
        if let Some(reset) = get("ratelimit-reset") {
            r.reset_at = Some(reset_at_from(reset as i64, Utc::now()));
        }
    }

    fn rate_of(&self, family: RateFamily) -> RateState {
        let map = self.rate.lock().unwrap_or_else(|e| e.into_inner());
        map.get(&family).copied().unwrap_or_default()
    }

    /// 下单的限流额度快用完时，下单要让路给撤单。返回需要等待的时间。
    pub fn place_wait(&self) -> Option<Duration> {
        let r = self.rate_of(RateFamily::Create);
        match (r.remaining, r.reset_at) {
            (Some(rem), Some(reset)) if rem <= 5 && reset > Utc::now() => Some(reset - Utc::now()),
            _ => None,
        }
    }

    /// 读接口（GET）的额度用完了：等到窗口重置再发（最多等 MAX_RATE_WAIT_MS）。以前读接口的余量
    /// 记下来却没人看，市场多、轮询密时一直撞 429，盘口、挂单列表、市场状态轮流读不到。
    fn read_wait(&self) -> Option<std::time::Duration> {
        let r = self.rate_of(RateFamily::Read);
        let reset = r.reset_at?;
        if r.remaining != Some(0) || reset <= Utc::now() {
            return None;
        }
        Some(
            (reset - Utc::now())
                .to_std()
                .unwrap_or_default()
                .min(std::time::Duration::from_millis(MAX_RATE_WAIT_MS)),
        )
    }

    /// 收到 429：这一族的额度按用完算；响应头没给重置时间就按 1 秒后。
    fn note_throttled(&self, family: RateFamily) {
        let mut map = self.rate.lock().unwrap_or_else(|e| e.into_inner());
        let r = map.entry(family).or_default();
        r.remaining = Some(0);
        let soon = Utc::now() + Duration::seconds(1);
        if r.reset_at.is_none_or(|t| t < soon) {
            r.reset_at = Some(soon);
        }
    }

    /// 撤单被限流后要等多久（撤单这一族的窗口重置时间）。
    fn reset_wait(&self) -> std::time::Duration {
        let r = self.rate_of(RateFamily::Cancel);
        r.reset_at
            .map(|t| (t - Utc::now()).to_std().unwrap_or_default())
            .unwrap_or(std::time::Duration::from_secs(1))
            .min(std::time::Duration::from_millis(MAX_RATE_WAIT_MS - 200))
            + std::time::Duration::from_millis(200)
    }

    /// 发一次请求。返回状态码、响应体，以及这次用的 JWT 的签发时间（重新登录时判断是否已被别人刷新）。
    /// 登录相关的请求 `with_auth = false`：不能带上已过期的旧 JWT，否则服务端可能直接回 401。
    async fn send_once(
        &self,
        method: &reqwest::Method,
        path: &str,
        body: Option<&Value>,
        with_auth: bool,
    ) -> Result<(u16, String, Option<DateTime<Utc>>), RestError> {
        let mut req = self.http.request(method.clone(), self.url(path));
        if let Some(k) = &self.api_key {
            let mut v = reqwest::header::HeaderValue::from_str(k)
                .map_err(|_| RestError::Transport("API key 含有非法字符".into()))?;
            v.set_sensitive(true);
            req = req.header(self.cfg.api_key_header.as_str(), v);
        }
        let mut used = None;
        if with_auth && let Some((jwt, issued)) = self.jwt.read().await.as_ref() {
            req = req.bearer_auth(jwt);
            used = Some(*issued);
        }
        if let Some(b) = body {
            req = req.json(b);
        }
        let resp = req
            .send()
            .await
            .map_err(|e| RestError::Transport(e.without_url().to_string()))?;
        let family = self.family(method, path);
        self.note_rate_limit(family, resp.headers());
        let status = resp.status().as_u16();
        if status == 429 {
            self.note_throttled(family);
        }
        let text = crate::net::read_text_limited(resp, crate::net::MAX_BODY)
            .await
            .map_err(RestError::Transport)?;
        Ok((status, text, used))
    }

    /// 发请求：401 时（JWT 过期）单飞重新登录并重试一次；200 但不是 JSON 视为错误。
    async fn request(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<&Value>,
    ) -> Result<Value, RestError> {
        let mut reauthed = false;
        let read = self.family(&method, path) == RateFamily::Read;
        loop {
            if read && let Some(wait) = self.read_wait() {
                debug!(
                    path,
                    wait_ms = wait.as_millis() as u64,
                    "读接口额度用完，等窗口重置"
                );
                tokio::time::sleep(wait).await;
            }
            let (status, text, used) = self.send_once(&method, path, body, true).await?;
            // 刚登录不到 1 分钟的 JWT 不会是过期：这种 401 多半是请求本身的问题（例如批量撤单里
            // 混了无效 id），不重新登录，免得二分拆批时每一步都触发一次登录
            let fresh = used.is_some_and(|t| Utc::now() - t < Duration::seconds(JWT_FRESH_SECS));
            if status == 401 && !reauthed && !fresh && self.cfg.use_jwt && self.wallet.is_some() {
                reauthed = true;
                self.reauth(used).await.map_err(|e| RestError::Status {
                    status: 401,
                    code: "reauth_failed".into(),
                    message: format!("{e:#}"),
                })?;
                continue;
            }
            if !(200..300).contains(&status) {
                return Err(parse_error(status, &text));
            }
            return serde_json::from_str(&text).map_err(|_| {
                RestError::Parse(format!(
                    "HTTP {status} 但响应不是 JSON（{} 字节）",
                    text.len()
                ))
            });
        }
    }

    /// 登录换 JWT：取待签名消息 → personal_sign → 提交。
    pub async fn authenticate(&self) -> Result<()> {
        let wallet = self
            .wallet
            .as_ref()
            .ok_or_else(|| anyhow!("没有钱包，无法登录"))?;
        let (status, text, _) = self
            .send_once(
                &reqwest::Method::GET,
                &self.cfg.auth_message_path,
                None,
                false,
            )
            .await
            .map_err(|e| anyhow!("{e}"))?;
        if status != 200 {
            bail!("获取登录消息失败：{}", parse_error(status, &text));
        }
        let msg: Value = serde_json::from_str(&text).context("登录消息不是 JSON")?;
        let message = msg
            .pointer("/data/message")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("登录消息响应里没有 data.message（字段：{:?}）", keys(&msg)))?
            .to_string();
        let sig = wallet.personal_sign(&message)?;
        let body = json!({
            "signer": address_hex(&wallet.address),
            "message": message,
            "signature": format!("0x{}", hex::encode(sig)),
        });
        let (status, text, _) = self
            .send_once(
                &reqwest::Method::POST,
                &self.cfg.auth_path,
                Some(&body),
                false,
            )
            .await
            .map_err(|e| anyhow!("{e}"))?;
        if status != 200 && status != 201 {
            bail!("登录失败：{}", parse_error(status, &text));
        }
        let resp: Value = serde_json::from_str(&text).context("登录响应不是 JSON")?;
        let token = resp
            .pointer("/data/token")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("登录响应里没有 data.token（字段：{:?}）", keys(&resp)))?
            .to_string();
        *self.jwt.write().await = Some((token, Utc::now()));
        info!("Predict 登录成功（JWT 有效期 24 小时，会自动续期）");
        Ok(())
    }

    /// 单飞重新登录：并发的 401 只触发一次登录。`failed_with` 是返回 401 的那次请求用的 JWT
    /// （发请求时记下的，而不是收到 401 之后再读）：如果现在的 JWT 已经不是它，说明别的请求已经刷新过了。
    async fn reauth(&self, failed_with: Option<DateTime<Utc>>) -> Result<()> {
        let mut last = self.auth_lock.lock().await;
        let current = self.jwt.read().await.as_ref().map(|(_, t)| *t);
        if current.is_some() && current != failed_with {
            return Ok(());
        }
        // 排在前面的请求刚为同一个失效的 JWT 登录过、失败了：一起失败。以前每个排队的请求都
        // 再登录一次、每次都要等超时，全程占着下单 / 撤单 / 读取的并发名额，所有请求都被卡住
        if let Some((with, at, err)) = &last.0
            && *with == failed_with
            && at.elapsed() < std::time::Duration::from_secs(AUTH_FAIL_SHARE_SECS)
        {
            bail!("刚才重新登录失败：{err}");
        }
        warn!("Predict 返回 401，重新登录");
        match self.authenticate().await {
            Ok(()) => {
                last.0 = None;
                Ok(())
            }
            Err(e) => {
                last.0 = Some((failed_with, std::time::Instant::now(), format!("{e:#}")));
                Err(e)
            }
        }
    }

    /// 定时续期：和 401 重新登录共用同一把锁，不会同时登录两次。
    pub async fn refresh_jwt(&self) -> Result<()> {
        let _g = self.auth_lock.lock().await;
        self.authenticate().await
    }

    pub async fn jwt_age(&self) -> Option<Duration> {
        self.jwt.read().await.as_ref().map(|(_, t)| Utc::now() - *t)
    }

    pub async fn market(&self, market_id: &str) -> Result<Value, RestError> {
        let path = self.cfg.market_path.replace("{market_id}", market_id);
        self.request(reqwest::Method::GET, &path, None).await
    }

    pub async fn orderbook(
        &self,
        market_id: &str,
        now: DateTime<Utc>,
    ) -> Result<L2Book, RestError> {
        let path = self.cfg.orderbook_path.replace("{market_id}", market_id);
        let v = self.request(reqwest::Method::GET, &path, None).await?;
        parse_orderbook(&v, now)
    }

    pub async fn create_order(&self, body: &Value) -> Result<CreateResult, RestError> {
        let v = self
            .request(
                reqwest::Method::POST,
                &self.cfg.create_order_path,
                Some(body),
            )
            .await?;
        parse_create_result(&v)
            .ok_or_else(|| RestError::Parse("下单响应缺少 data.orderId / data.orderHash".into()))
    }

    /// 撤单，被限流时等到窗口重置再试（最多重试 2 次）。只给不占并发额度的场合用
    /// （启动清残单、cancel-all）；运行中的撤单走 [`remove_paced`]，等待时不占撤单名额。
    async fn remove(&self, by_hash: bool, items: &[String]) -> Result<RemoveResult, RestError> {
        let mut attempt = 0;
        loop {
            match self.remove_once(by_hash, items).await {
                Err(e) if e.status() == Some(429) && attempt < 2 => {
                    attempt += 1;
                    let wait = self.reset_wait();
                    warn!("撤单被限流，{} 毫秒后重试", wait.as_millis());
                    tokio::time::sleep(wait).await;
                }
                other => return other,
            }
        }
    }

    pub async fn remove_orders(&self, ids: &[String]) -> Result<RemoveResult, RestError> {
        self.remove(false, ids).await
    }

    /// 只发一次的撤单请求，不在内部等限流。
    pub async fn remove_once(
        &self,
        by_hash: bool,
        items: &[String],
    ) -> Result<RemoveResult, RestError> {
        let (path, key) = if by_hash {
            (&self.cfg.cancel_by_hash_path, "hashes")
        } else {
            (&self.cfg.cancel_orders_path, "ids")
        };
        let body = json!({ "data": { key: items } });
        self.request(reqwest::Method::POST, path, Some(&body))
            .await
            .map(|v| parse_remove_result(&v))
    }

    /// 按 id 撤单，并处理“整批 401”：官方说明一批里只要有一个 id 不属于我们，整批返回 401。
    /// 二分拆开，定位出坏 id（记入 `invalid`），其余照常撤掉。启动清残单、cancel-all、撤账本外挂单都用它。
    /// `permits`：运行中传撤单名额，每个请求只在发出时占一个（等限流、拆批之间都不占）。
    pub async fn remove_orders_split(
        &self,
        ids: &[String],
        permits: Option<&Arc<Semaphore>>,
    ) -> Result<RemoveResult, RestError> {
        let mut total = RemoveResult::default();
        let mut stack: Vec<Vec<String>> = ids.chunks(REMOVE_BATCH).map(|c| c.to_vec()).collect();
        let jwt_at_start = self.jwt.read().await.as_ref().map(|(_, t)| *t);
        let mut auth_checked = false;
        while let Some(batch) = stack.pop() {
            let result = match permits {
                Some(p) => remove_paced(self, p, false, &batch).await,
                None => self.remove_orders(&batch).await,
            };
            match result {
                Ok(r) => total.merge(r),
                Err(e) if e.status() == Some(401) && e.code() != "reauth_failed" => {
                    // 整批 401 也可能是登录失效（刚登录不久就被别处的登录顶掉时，请求里不会自动
                    // 重新登录）：先确认登录有效（别人已经重新登录过就不用再登），再拆批找坏 id。
                    // 否则每一张好单都会被当成“不属于这个账户”
                    if !auth_checked && self.cfg.use_jwt && self.wallet.is_some() {
                        auth_checked = true;
                        self.reauth(jwt_at_start)
                            .await
                            .map_err(|e| RestError::Status {
                                status: 401,
                                code: "reauth_failed".into(),
                                message: format!("{e:#}"),
                            })?;
                        stack.push(batch);
                        continue;
                    }
                    if batch.len() == 1 {
                        warn!(id = %batch[0], "撤单 401：这个订单 id 不属于当前账户或已失效");
                        total.invalid.extend(batch);
                    } else {
                        let mid = batch.len() / 2;
                        stack.push(batch[mid..].to_vec());
                        stack.push(batch[..mid].to_vec());
                    }
                }
                Err(e) => return Err(e),
            }
        }
        Ok(total)
    }

    pub async fn remove_orders_by_hash(
        &self,
        hashes: &[String],
    ) -> Result<RemoveResult, RestError> {
        self.remove(true, hashes).await
    }

    /// 当前钱包所有 OPEN 订单（分页）。
    pub async fn open_orders(&self) -> Result<Vec<VenueOrder>, RestError> {
        let mut out = Vec::new();
        let mut after: Option<String> = None;
        let mut cursors: HashSet<String> = HashSet::new();
        for _ in 0..OPEN_ORDER_PAGES {
            let mut path = format!("{}?status=OPEN&first=150", self.cfg.orders_path);
            if let Some(c) = &after {
                path.push_str(&format!("&after={}", url_encode(c)));
            }
            let v = self.request(reqwest::Method::GET, &path, None).await?;
            // 200 但没有 data 数组：当作错误，绝不能当成“没有挂单”（那会让所有活单被当作已消失）
            let items = v
                .get("data")
                .and_then(Value::as_array)
                .ok_or_else(|| RestError::Parse("GET /v1/orders 的响应里没有 data 数组".into()))?;
            let page: Vec<VenueOrder> = items.iter().filter_map(parse_venue_order).collect();
            if page.len() < items.len() {
                warn!(
                    bad = items.len() - page.len(),
                    "有挂单数据格式不对，已跳过（它们会按 hash 单独核对）"
                );
            }
            let n = items.len();
            out.extend(page);
            after = v
                .get("cursor")
                .and_then(as_string)
                .filter(|c| !c.is_empty());
            if after.is_none() || n == 0 {
                return Ok(out);
            }
            // 游标重复：接口在原地打转，再拉只会是重复数据
            if let Some(c) = &after
                && !cursors.insert(c.clone())
            {
                return Err(RestError::Parse(format!(
                    "GET /v1/orders 返回了重复的翻页游标（第 {} 页），挂单列表拉不完",
                    cursors.len() + 1
                )));
            }
        }
        // 拉不完就是错误，不能当成完整列表：启动时会漏掉遗留挂单，cancel-all 会漏撤
        Err(RestError::Parse(format!(
            "自己的挂单超过 {OPEN_ORDER_PAGES} 页仍没拉完"
        )))
    }

    /// 按 hash 查订单。只有交易所明确回 404 才返回 None；200 但内容不对是错误
    /// （网关异常的 200 不能当成“订单不存在”，否则活单会被当成已撤）。
    pub async fn order_by_hash(&self, hash: &str) -> Result<Option<VenueOrder>, RestError> {
        let path = self.cfg.order_by_hash_path.replace("{hash}", hash);
        match self.request(reqwest::Method::GET, &path, None).await {
            Ok(v) => parse_order_response(&v).map(Some),
            Err(e) if e.status() == Some(404) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// 某个市场的持仓：token id → (股数 wei, 平均买入价 USD)。按游标翻页；平均价不是正数当作拿不到。
    pub async fn positions(
        &self,
        market_id: &str,
    ) -> Result<HashMap<String, (u128, Option<f64>)>, RestError> {
        let mut out = HashMap::new();
        let mut after: Option<String> = None;
        for _ in 0..OPEN_ORDER_PAGES {
            let mut path = format!(
                "{}?marketId={}&first=150",
                self.cfg.positions_path,
                url_encode(market_id)
            );
            if let Some(c) = &after {
                path.push_str(&format!("&after={}", url_encode(c)));
            }
            let v = self.request(reqwest::Method::GET, &path, None).await?;
            let items = v.get("data").and_then(Value::as_array).ok_or_else(|| {
                RestError::Parse("GET /v1/positions 的响应里没有 data 数组".into())
            })?;
            for row in items {
                let Some(token) = row.pointer("/outcome/onChainId").and_then(as_string) else {
                    continue;
                };
                let amount = wei(row.get("amount")).unwrap_or(0);
                let avg = row
                    .get("averageBuyPriceUsd")
                    .and_then(num)
                    .filter(|a| a.is_finite() && *a > 0.0 && *a <= 1.0);
                out.insert(token, (amount, avg));
            }
            after = v
                .get("cursor")
                .and_then(as_string)
                .filter(|c| !c.is_empty());
            if after.is_none() || items.is_empty() {
                return Ok(out);
            }
        }
        Err(RestError::Parse(format!(
            "持仓超过 {OPEN_ORDER_PAGES} 页仍没拉完"
        )))
    }

    async fn rpc(&self, method: &str, params: Value) -> Result<Value> {
        let body = json!({ "jsonrpc": "2.0", "id": 1, "method": method, "params": params });
        let resp = self
            .http
            .post(&self.rpc_url)
            .json(&body)
            .send()
            .await
            .map_err(|e| anyhow!("RPC 请求失败: {}", e.without_url()))?
            .error_for_status()
            .map_err(|e| anyhow!("RPC HTTP 错误: {}", e.without_url()))?;
        let body = crate::net::read_limited(resp, crate::net::MAX_BODY)
            .await
            .map_err(|e| anyhow!("读取 RPC 响应：{e}"))?;
        serde_json::from_slice(&body).map_err(|e| anyhow!("RPC 响应不是 JSON: {e}"))
    }

    pub async fn block_number(&self) -> Result<u64> {
        parse_block_number(&self.rpc("eth_blockNumber", json!([])).await?)
    }

    /// RPC 节点所在链的 id（`eth_chainId`）。
    pub async fn chain_id(&self) -> Result<u64> {
        parse_block_number(&self.rpc("eth_chainId", json!([])).await?)
            .context("解析 eth_chainId 失败")
    }

    /// 在指定区块读余额（同一区块读 A、B 两个 token，避免两次读取跨区块）。
    pub async fn erc1155_balance_at(
        &self,
        contract: &str,
        owner: &Address,
        token_id: &str,
        block: u64,
    ) -> Result<u128> {
        let params = json!([{ "to": contract, "data": balance_of_calldata(owner, token_id)? }, format!("0x{block:x}")]);
        parse_uint_result(&self.rpc("eth_call", params).await?)
    }

    pub async fn erc20_balance(&self, contract: &str, owner: &Address) -> Result<u128> {
        let params = json!([{ "to": contract, "data": erc20_balance_calldata(owner) }, "latest"]);
        parse_uint_result(&self.rpc("eth_call", params).await?)
    }

    /// `owner` 允许 `spender` 动用多少 `contract`（ERC-20）。
    pub async fn erc20_allowance(
        &self,
        contract: &str,
        owner: &Address,
        spender: &Address,
    ) -> Result<u128> {
        let params =
            json!([{ "to": contract, "data": erc20_allowance_calldata(owner, spender) }, "latest"]);
        parse_uint_result_saturating(&self.rpc("eth_call", params).await?)
    }

    pub async fn erc20_balance_at(
        &self,
        contract: &str,
        owner: &Address,
        block: u64,
    ) -> Result<u128> {
        let params = json!([{ "to": contract, "data": erc20_balance_calldata(owner) }, format!("0x{block:x}")]);
        parse_uint_result(&self.rpc("eth_call", params).await?)
    }
}

fn keys(v: &Value) -> Vec<String> {
    v.as_object()
        .map(|o| o.keys().cloned().collect())
        .unwrap_or_default()
}

// ───────────────────────── 市场元数据核对 ─────────────────────────

#[derive(Debug, Clone)]
pub struct PredictMarket {
    pub id: MarketId,
    pub market_id: String,
    pub token_a: String,
    pub token_b: String,
    pub outcome_a_name: String,
    pub outcome_b_name: String,
    pub neg_risk: bool,
    pub yield_bearing: bool,
    pub fee_rate_bps: u32,
    pub book_outcome: BookOutcome,
    pub tick: f64,
    pub start: DateTime<Utc>,
    cfg_neg_risk: Option<bool>,
    cfg_yield_bearing: Option<bool>,
    cfg_fee: Option<u32>,
    cfg_book_outcome: Option<BookOutcome>,
}

impl PredictMarket {
    pub fn from_config(m: &MarketConfig, tick: f64) -> Option<Self> {
        let p = m.predict.as_ref()?;
        Some(Self {
            id: m.id.clone(),
            market_id: p.market_id.trim().to_string(),
            token_a: p.token_a.trim().to_string(),
            token_b: p.token_b.trim().to_string(),
            outcome_a_name: p
                .outcome_a_name
                .clone()
                .unwrap_or_else(|| m.outcome_a.clone()),
            outcome_b_name: p
                .outcome_b_name
                .clone()
                .unwrap_or_else(|| m.outcome_b.clone()),
            neg_risk: p.neg_risk.unwrap_or(false),
            yield_bearing: p.yield_bearing.unwrap_or(false),
            fee_rate_bps: p.fee_rate_bps.unwrap_or(0),
            book_outcome: p.book_outcome.unwrap_or(BookOutcome::A),
            tick,
            start: m.start_time,
            cfg_neg_risk: p.neg_risk,
            cfg_yield_bearing: p.yield_bearing,
            cfg_fee: p.fee_rate_bps,
            cfg_book_outcome: p.book_outcome,
        })
    }

    /// 用 `GET /v1/markets/{id}` 的结果核对并补全配置。任何不一致都直接报错（宁可不启动）。
    pub fn apply_meta(&mut self, v: &Value) -> Result<()> {
        let d = v.get("data").unwrap_or(v);
        let outcomes = d
            .get("outcomes")
            .and_then(Value::as_array)
            .ok_or_else(|| anyhow!("{}: 市场信息里没有 outcomes", self.id))?;
        // 风控假设 A + B 两个结果、各 1 USDT 兑付：多结果市场会让最坏亏损算错
        if outcomes.len() != 2 {
            bail!(
                "{}: 这个 Predict 市场有 {} 个结果，只支持两个结果的市场",
                self.id,
                outcomes.len()
            );
        }
        // 报价和模拟盘都假设挂单方不收手续费（官方 makerFeeBps 恒为 0）：不是 0 就停
        if let Some(maker) = d
            .get("makerFeeBps")
            .and_then(|x| as_string(x).and_then(|s| s.parse::<f64>().ok()))
            && maker > 0.0
        {
            bail!(
                "{}: 市场 makerFeeBps = {maker}，挂单要付手续费，与报价假设不符，拒绝启动",
                self.id
            );
        }
        let find = |token: &str| {
            outcomes
                .iter()
                .find(|o| o.get("onChainId").and_then(as_string).as_deref() == Some(token))
        };
        let oa = find(&self.token_a).ok_or_else(|| {
            anyhow!(
                "{}: token_a 不在 Predict 市场 {} 的结果里（结果：{:?}）",
                self.id,
                self.market_id,
                outcomes
                    .iter()
                    .filter_map(|o| o.get("name").and_then(as_string))
                    .collect::<Vec<_>>()
            )
        })?;
        let ob = find(&self.token_b).ok_or_else(|| {
            anyhow!(
                "{}: token_b 不在 Predict 市场 {} 的结果里",
                self.id,
                self.market_id
            )
        })?;
        let name = |o: &Value| o.get("name").and_then(as_string).unwrap_or_default();
        if normalize_name(&name(oa)) != normalize_name(&self.outcome_a_name)
            || normalize_name(&name(ob)) != normalize_name(&self.outcome_b_name)
        {
            bail!(
                "{}: Predict 结果名字是 A='{}' B='{}'，配置是 A='{}' B='{}'。token 可能配反；\
                 确认无误后在 [markets.predict] 里填 outcome_a_name / outcome_b_name",
                self.id,
                name(oa),
                name(ob),
                self.outcome_a_name,
                self.outcome_b_name
            );
        }
        // 订单簿以 indexSet = 1 的结果计价。两个结果的 indexSet 必须一个是 1、一个是 2，
        // 否则看不出盘口按哪个结果计价（以前只看 A 的，B 的缺失或重复都没发现）
        let index_of = |o: &Value| o.get("indexSet").and_then(Value::as_u64);
        let book_outcome = match (index_of(oa), index_of(ob)) {
            (Some(1), Some(2)) => BookOutcome::A,
            (Some(2), Some(1)) => BookOutcome::B,
            (a, b) => bail!(
                "{}: 两个结果的 indexSet 是 {a:?} / {b:?}，应当一个是 1、一个是 2",
                self.id
            ),
        };
        if let Some(c) = self.cfg_book_outcome
            && c != book_outcome
        {
            bail!(
                "{}: 配置的 book_outcome = {c:?}，但市场的 indexSet=1 结果是 {book_outcome:?}",
                self.id
            );
        }
        self.book_outcome = book_outcome;
        for (field, cfg, key) in [
            ("neg_risk", self.cfg_neg_risk, "isNegRisk"),
            ("yield_bearing", self.cfg_yield_bearing, "isYieldBearing"),
        ] {
            let actual = d
                .get(key)
                .and_then(Value::as_bool)
                .ok_or_else(|| anyhow!("{}: 市场信息里没有 {key}", self.id))?;
            if cfg.is_some_and(|c| c != actual) {
                bail!(
                    "{}: 配置的 {field} 与市场的 {key} = {actual} 不一致",
                    self.id
                );
            }
            match field {
                "neg_risk" => self.neg_risk = actual,
                _ => self.yield_bearing = actual,
            }
        }
        let market_fee = d
            .get("feeRateBps")
            .and_then(Value::as_u64)
            .ok_or_else(|| anyhow!("{}: 市场信息里没有 feeRateBps", self.id))?
            as u32;
        let fee = self.cfg_fee.unwrap_or(market_fee).max(market_fee);
        if fee > 1000 {
            bail!("{}: 签名费率 {fee} bps 超过交易所上限 1000", self.id);
        }
        if self.cfg_fee.is_some_and(|c| c < market_fee) {
            warn!(market = %self.id, "配置的 fee_rate_bps 低于市场费率 {market_fee}，按市场费率签名（挂单方实际不收费）");
        }
        self.fee_rate_bps = fee;
        let precision = d
            .get("decimalPrecision")
            .and_then(Value::as_u64)
            .ok_or_else(|| anyhow!("{}: 市场信息里没有 decimalPrecision", self.id))?;
        if precision > 18 {
            bail!("{}: 市场的 decimalPrecision = {precision} 不合理", self.id);
        }
        let min_tick = 10f64.powi(-(precision as i32));
        let ratio = self.tick / min_tick;
        if self.tick + 1e-12 < min_tick || (ratio - ratio.round()).abs() > 1e-6 {
            bail!(
                "{}: quoter.tick = {} 与市场价格精度（{precision} 位小数，最小 {min_tick}）不兼容",
                self.id,
                self.tick
            );
        }
        Ok(())
    }
}

/// 市场能否挂单（只挂 post-only 单）。
pub fn tradable(v: &Value, post_only: bool) -> (bool, String) {
    let d = v.get("data").unwrap_or(v);
    let ts = d
        .get("tradingStatus")
        .and_then(Value::as_str)
        .unwrap_or("?");
    let st = d.get("status").and_then(Value::as_str).unwrap_or("?");
    let ts_ok = ts == "OPEN" || (post_only && ts == "MATCHING_NOT_ENABLED");
    let st_ok = matches!(st, "REGISTERED" | "UNPAUSED");
    (ts_ok && st_ok, format!("tradingStatus={ts} status={st}"))
}

// ───────────────────────── 执行器状态机（纯逻辑，可测试）─────────────────────────

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TState {
    /// 下单请求在途
    Placing,
    /// 交易所已接单（201）
    Open,
    /// 下单结果未知：正在按 hash 查
    Unknown,
    /// 已发撤单请求（或撤单结果待查）
    Cancelling,
    /// 交易所已撮合（FILLED），链上结算未完成：等 amountFilled 到齐，期间不能当作已结束
    Settling,
    /// 已终结（撤销/成交完/过期/作废）：继续观察一段时间，等撤单前已撮合部分的链上结算
    Final,
}

/// 到 `next_check` 时要做的事（显式区分，避免把“查单”错发成“撤单”）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NextAction {
    /// 按 hash 查订单状态
    Query,
    /// 重发撤单
    Remove,
}

/// 交易所 `amount` / `amountFilled` 的单位。官方文档没写，所以每张单第一次拿到订单数据时，
/// 用 `amount` 和本地记录的股数 / 金额比对来判定；两个都对不上就不记账、熔断该市场。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AmountUnit {
    Shares,
    Usdt,
}

/// 一张单的股数和对应的 USDT 金额（wei）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct OrderQty {
    pub shares: u128,
    /// 买单的 makerAmount、卖单的 takerAmount
    pub usdt: u128,
}

#[derive(Debug, Clone)]
pub struct Tracked {
    pub client_id: u64,
    pub market: MarketId,
    pub exec: Execution,
    pub quote_price: f64,
    pub hash: String,
    pub order_id: Option<String>,
    pub state: TState,
    pub cancel_requested: bool,
    pub qty: OrderQty,
    pub unit: Option<AmountUnit>,
    /// 交易所报的累计成交量（交易所单位；成交去重用）
    pub raw_filled: u128,
    /// 已回报给引擎的累计成交股数（wei）
    pub filled_wei: u128,
    pub created_at: DateTime<Utc>,
    pub final_at: Option<DateTime<Utc>>,
    pub settling_since: Option<DateTime<Utc>>,
    pub next_check: Option<DateTime<Utc>>,
    pub next_action: NextAction,
    /// 有在途的查询 / 撤单请求：不重复发，也不在返回前清理
    pub in_flight: bool,
    pub in_flight_since: Option<DateTime<Utc>>,
    pub checks: u32,
    /// 应在簿上的单连续“查不到”（404）的次数
    pub not_found: u32,
    /// 第几次发请求（每次 `begin` 加一）。回执带着发请求时的号，对不上的是过时的回执，丢掉：
    /// 在途超时后又发了新请求，旧请求的回执晚到时不能改掉新状态
    pub op: u64,
    /// 连续查询失败次数（退避用）
    pub errors: u32,
    /// 已告诉引擎这张单结束了（Cancelled / Rejected / 成交完）
    pub engine_closed: bool,
    /// 已因异常（单位对不上、结算超时）上报过
    pub faulted: bool,
    /// 在途的请求是撤单（不是查询）。撤单可以取代在途的查询（查询的回执按请求号作废），
    /// 不用等它：读接口被限流时查询可能要等一分钟，撤单不能陪着等
    pub in_flight_remove: bool,
    /// 下单请求还没有回执（请求在排队、在途、在重新登录）。这期间按 hash 查到的 404 不算数：
    /// 请求可能还没到交易所。以前下单拖过 120 秒就开始查，三次 404 后当成没下成并且不再跟踪，
    /// 迟到的回执被丢掉，交易所上留下一张没人记账的活单
    pub create_pending: bool,
}

impl Tracked {
    fn schedule(&mut self, at: DateTime<Utc>, action: NextAction) {
        self.next_check = Some(at);
        self.next_action = action;
    }

    /// 发出请求：标记在途。
    fn begin(&mut self, now: DateTime<Utc>) {
        self.in_flight = true;
        self.in_flight_since = Some(now);
        self.next_check = None;
        self.op += 1;
    }

    /// 交易所单位 → 股（wei）。
    fn to_shares(&self, raw: u128) -> u128 {
        match self.unit {
            Some(AmountUnit::Usdt) if self.qty.usdt > 0 => {
                ((raw as f64) * (self.qty.shares as f64) / (self.qty.usdt as f64)).round() as u128
            }
            _ => raw,
        }
    }

    fn fully_filled(&self) -> bool {
        self.qty.shares > 0
            && self.filled_wei + (self.qty.shares / 1_000_000).max(1) >= self.qty.shares
    }

    fn watching(&self, now: DateTime<Utc>, settle_watch: Duration) -> bool {
        self.final_at.is_none_or(|f| now - f < settle_watch)
    }
}

/// 两个金额是否相同（允许 1e-6 相对误差，至少 1e-6 股 / 美元）。
fn near(x: u128, y: u128) -> bool {
    let tol = (y / 1_000_000).max(1_000_000_000_000);
    x.abs_diff(y) <= tol
}

/// 需要执行的 I/O。
#[derive(Debug, Clone, PartialEq)]
pub enum IoAction {
    RemoveIds {
        client_ids: Vec<u64>,
        ids: Vec<String>,
    },
    RemoveHashes {
        client_ids: Vec<u64>,
        hashes: Vec<String>,
    },
    QueryHash {
        client_id: u64,
        hash: String,
    },
    /// 交易所里有、本地账本里没有的挂单（上次运行遗留、超时丢失……）：撤掉
    RemoveOrphans {
        ids: Vec<String>,
    },
}

#[derive(Debug, Default)]
pub struct ExecState {
    pub tracked: HashMap<u64, Tracked>,
    by_hash: HashMap<String, u64>,
    /// 我们管理的 token → 市场
    pub tokens: HashMap<String, MarketId>,
    /// 预期链上余额（wei）：启动基线 + 已回报的成交
    expected: HashMap<MarketId, (i128, i128)>,
    mismatch: HashMap<MarketId, u32>,
    last_block: HashMap<MarketId, u64>,
    guard_halted: HashSet<MarketId>,
    /// 账本外挂单最近一次发撤单的时间（去重）
    orphan_sent: HashMap<String, DateTime<Utc>>,
    pub settle_watch: Duration,
}

/// 新接受的单在 OPEN 列表里缺席超过这么久，才去按 hash 查它的终态。
const OPEN_LIST_GRACE_SECS: i64 = 3;
/// 订单在接单后这么短时间内就被交易所取消、且没有成交：多半是 post-only 会成交、或余额检查失败。
const EARLY_CANCEL_SECS: i64 = 15;
/// 链上余额允许的误差（股）。
const BALANCE_TOLERANCE: f64 = 0.01;
/// 应在簿上的单连续这么多次查不到（404），才当作已不存在（防主从延迟的假 404）。
const NOT_FOUND_CONFIRM: u32 = 3;
/// 账本外挂单的撤单请求，同一个 id 这么久内不重复发。
const ORPHAN_RESEND_SECS: i64 = 10;
/// 已撮合、等结算的单多久查一次。
const SETTLING_POLL_SECS: i64 = 2;
/// 在途请求超过这么久没回来：当作丢了，重新查。必须比最慢的正常请求还长：撤单遇到限流
/// 要等限流重置（每次最多约 60 秒、重试两次），每次请求还可能先重新登录（两个请求）。
/// 以前是 60 秒，正常等限流的撤单还没回来就又发一次，回执交叉、状态被旧回执改乱。
/// 就算真的超时了，旧请求晚到的回执也会被丢掉（见 `Tracked::op`）。
const IN_FLIGHT_TIMEOUT_SECS: i64 = 300;
/// HTTP 请求超时（秒）。
const HTTP_TIMEOUT_SECS: u64 = 10;
/// 撤单被限流（429）时最多重试几次（见 `remove_paced`）。
const REMOVE_429_RETRIES: u32 = 2;
/// 等限流重置最多等多久（毫秒，见 `PredictRest::reset_wait`）。
const MAX_RATE_WAIT_MS: u64 = 60_200;
/// 下单请求发出去这么久还没有结果：先按 hash 查一查（交易所可能已经接单、只是回执慢）。
/// 回执到之前查到的 404 不算数（见 `Tracked::create_pending`）。
const PLACING_TIMEOUT_SECS: i64 = 120;

/// 下单任务的回执：任务不管怎么结束（正常、出错、panic）都会给执行状态回一个结果，
/// 订单不会一直停在“下单中 / 回执未到”。
struct PlaceReply {
    itx: mpsc::UnboundedSender<Internal>,
    client_id: u64,
    sent: bool,
}

impl PlaceReply {
    fn send(mut self, result: Result<CreateResult, RestError>) {
        self.sent = true;
        let _ = self.itx.send(Internal::Placed {
            client_id: self.client_id,
            result,
        });
    }
}

impl Drop for PlaceReply {
    fn drop(&mut self) {
        if !self.sent {
            let _ = self.itx.send(Internal::Placed {
                client_id: self.client_id,
                result: Err(RestError::Transport("下单任务异常结束，结果未知".into())),
            });
        }
    }
}

fn fill_report(t: &Tracked, delta_wei: u128, total_raw: u128, now: DateTime<Utc>) -> ExecReport {
    ExecReport::Fill {
        market: t.market.clone(),
        client_id: t.client_id,
        fill_id: format!("{}:{}", t.hash, total_raw),
        price: t.quote_price,
        shares: delta_wei as f64 / WEI as f64,
        // 我们只挂 post-only 单（maker），Predict 挂单方不收手续费
        fee: 0.0,
        ts: now,
    }
}

impl ExecState {
    pub fn new(markets: &[PredictMarket], settle_watch: Duration) -> Self {
        let mut s = Self {
            settle_watch,
            ..Default::default()
        };
        for m in markets {
            s.tokens.insert(m.token_a.clone(), m.id.clone());
            s.tokens.insert(m.token_b.clone(), m.id.clone());
        }
        s
    }

    #[allow(clippy::too_many_arguments)]
    pub fn track(
        &mut self,
        client_id: u64,
        market: MarketId,
        exec: Execution,
        price: f64,
        hash: String,
        qty: OrderQty,
        now: DateTime<Utc>,
    ) {
        let hash = hash.to_lowercase();
        self.by_hash.insert(hash.clone(), client_id);
        self.tracked.insert(
            client_id,
            Tracked {
                client_id,
                market,
                exec,
                quote_price: price,
                hash,
                order_id: None,
                state: TState::Placing,
                cancel_requested: false,
                qty,
                unit: None,
                raw_filled: 0,
                filled_wei: 0,
                created_at: now,
                final_at: None,
                settling_since: None,
                next_check: None,
                next_action: NextAction::Query,
                in_flight: false,
                in_flight_since: None,
                checks: 0,
                not_found: 0,
                op: 0,
                errors: 0,
                engine_closed: false,
                faulted: false,
                in_flight_remove: false,
                create_pending: true,
            },
        );
    }

    fn forget(&mut self, client_id: u64) {
        if let Some(t) = self.tracked.remove(&client_id) {
            self.by_hash.remove(&t.hash);
        }
    }

    /// 已经有撤单在途（不是查询）：不再发新的撤单。
    fn remove_in_flight(t: &Tracked) -> bool {
        t.in_flight && t.in_flight_remove
    }

    fn remove_action(t: &mut Tracked) -> IoAction {
        t.in_flight_remove = true;
        match &t.order_id {
            Some(id) => IoAction::RemoveIds {
                client_ids: vec![t.client_id],
                ids: vec![id.clone()],
            },
            None => IoAction::RemoveHashes {
                client_ids: vec![t.client_id],
                hashes: vec![t.hash.clone()],
            },
        }
    }

    /// 把这些单一起撤（按 id / hash 分组）。
    fn batch_remove(&mut self, client_ids: &[u64], now: DateTime<Utc>) -> Vec<IoAction> {
        let mut by_id: (Vec<u64>, Vec<String>) = Default::default();
        let mut by_hash: (Vec<u64>, Vec<String>) = Default::default();
        for cid in client_ids {
            let Some(t) = self.tracked.get_mut(cid) else {
                continue;
            };
            t.begin(now);
            t.in_flight_remove = true;
            match &t.order_id {
                Some(id) => {
                    by_id.0.push(*cid);
                    by_id.1.push(id.clone());
                }
                None => {
                    by_hash.0.push(*cid);
                    by_hash.1.push(t.hash.clone());
                }
            }
        }
        let mut out = Vec::new();
        if !by_id.0.is_empty() {
            out.push(IoAction::RemoveIds {
                client_ids: by_id.0,
                ids: by_id.1,
            });
        }
        if !by_hash.0.is_empty() {
            out.push(IoAction::RemoveHashes {
                client_ids: by_hash.0,
                hashes: by_hash.1,
            });
        }
        out
    }

    fn query_action(t: &mut Tracked) -> IoAction {
        t.in_flight_remove = false;
        IoAction::QueryHash {
            client_id: t.client_id,
            hash: t.hash.clone(),
        }
    }

    pub fn on_cancel(
        &mut self,
        client_id: u64,
        market: &str,
        now: DateTime<Utc>,
    ) -> (Vec<ExecReport>, Vec<IoAction>) {
        let Some(t) = self.tracked.get_mut(&client_id) else {
            // 执行通道早就不跟踪这张单：它确实已经结束了
            return (
                vec![ExecReport::CancelRejected {
                    market: market.to_string(),
                    client_id,
                    reason: "执行通道没有这张单（已结束）".into(),
                    gone: true,
                }],
                vec![],
            );
        };
        t.cancel_requested = true;
        match t.state {
            // 下单回执 / 按 hash 查询之后再撤
            TState::Placing | TState::Unknown => (vec![], vec![]),
            // 已经成交了，撤不掉：再告诉引擎一次它在等结算
            TState::Settling => (
                vec![ExecReport::Settling {
                    market: t.market.clone(),
                    client_id,
                }],
                vec![],
            ),
            TState::Open | TState::Cancelling => {
                t.state = TState::Cancelling;
                if Self::remove_in_flight(t) {
                    // 已有撤单在途：等它回来再决定
                    return (vec![], vec![]);
                }
                // 在途的只是查询：直接撤，取代那次查询（它的回执按请求号作废）
                t.begin(now);
                (vec![], vec![Self::remove_action(t)])
            }
            TState::Final => {
                let mut reports = vec![];
                if !t.engine_closed {
                    t.engine_closed = true;
                    reports.push(ExecReport::Cancelled {
                        market: t.market.clone(),
                        client_id,
                    });
                }
                (reports, vec![])
            }
        }
    }

    /// 全撤：按 id / hash 分组，每批最多 100 个。
    pub fn on_cancel_all(&mut self, market: Option<&str>, now: DateTime<Utc>) -> Vec<IoAction> {
        let mut by_id: Vec<(u64, String)> = Vec::new();
        let mut by_hash: Vec<(u64, String)> = Vec::new();
        for t in self.tracked.values_mut() {
            if market.is_some_and(|m| m != t.market) {
                continue;
            }
            t.cancel_requested = true;
            if !matches!(t.state, TState::Open | TState::Cancelling) {
                continue;
            }
            // 先标成“撤单中”。已经有撤单在途就等它；在途的只是查询的话直接撤（取代那次查询，
            // 它的回执按请求号作废）——查询可能在等读接口限流，撤单不能陪着等
            t.state = TState::Cancelling;
            if Self::remove_in_flight(t) {
                continue;
            }
            t.begin(now);
            t.in_flight_remove = true;
            match &t.order_id {
                Some(id) => by_id.push((t.client_id, id.clone())),
                None => by_hash.push((t.client_id, t.hash.clone())),
            }
        }
        let mut out = Vec::new();
        for chunk in by_id.chunks(REMOVE_BATCH) {
            out.push(IoAction::RemoveIds {
                client_ids: chunk.iter().map(|(c, _)| *c).collect(),
                ids: chunk.iter().map(|(_, i)| i.clone()).collect(),
            });
        }
        for chunk in by_hash.chunks(REMOVE_BATCH) {
            out.push(IoAction::RemoveHashes {
                client_ids: chunk.iter().map(|(c, _)| *c).collect(),
                hashes: chunk.iter().map(|(_, h)| h.clone()).collect(),
            });
        }
        out
    }

    pub fn on_placed(
        &mut self,
        client_id: u64,
        result: Result<CreateResult, RestError>,
        now: DateTime<Utc>,
    ) -> (Vec<ExecReport>, Vec<IoAction>) {
        let Some(t) = self.tracked.get_mut(&client_id) else {
            // 已经不跟踪的单（不应该发生）却下成功了：它在簿上、没人记账，马上撤掉
            if let Ok(r) = &result {
                error!(client_id, order_id = %r.order_id, "收到一张已不再跟踪的订单的下单成功回执：立即撤掉，请核对是否有成交");
                return (
                    vec![],
                    vec![IoAction::RemoveOrphans {
                        ids: vec![r.order_id.clone()],
                    }],
                );
            }
            return (vec![], vec![]);
        };
        t.create_pending = false;
        let market = t.market.clone();
        if !matches!(t.state, TState::Placing | TState::Unknown) {
            // 查询已经先一步确定了状态：回执只补 order id，不回退状态
            if let Ok(r) = &result
                && t.order_id.is_none()
            {
                t.order_id = Some(r.order_id.clone());
            }
            return (vec![], vec![]);
        }
        match result {
            Ok(r) => {
                if r.order_hash != t.hash {
                    warn!(market = %market, client_id, ours = %t.hash, venue = %r.order_hash, "交易所返回的订单 hash 与本地计算不一致");
                }
                t.order_id = Some(r.order_id.clone());
                t.state = TState::Open;
                t.next_check = None;
                // 交易所刚确认了这张单：之前查不到的次数（请求还没到 / 读副本延迟）作废
                t.not_found = 0;
                let mut actions = vec![];
                if t.cancel_requested {
                    // 引擎早就要撤：现在知道它在簿上了，撤掉（在途的查询被取代）
                    t.state = TState::Cancelling;
                    if !Self::remove_in_flight(t) {
                        t.begin(now);
                        actions.push(Self::remove_action(t));
                    }
                }
                (
                    vec![ExecReport::Accepted {
                        market,
                        client_id,
                        venue_id: r.order_id,
                    }],
                    actions,
                )
            }
            Err(e) if e.outcome_unknown() => {
                // 交易所可能已经接单：不能当成“被拒”，否则会重复下单、原单变孤儿
                t.state = TState::Unknown;
                t.schedule(now, NextAction::Query);
                (
                    vec![ExecReport::PlaceUnknown {
                        market,
                        client_id,
                        reason: e.to_string(),
                    }],
                    vec![],
                )
            }
            Err(e) => {
                self.forget(client_id);
                (
                    vec![ExecReport::Rejected {
                        market,
                        client_id,
                        reason: format!("{}: {e}", e.code()),
                    }],
                    vec![],
                )
            }
        }
    }

    pub fn on_removed(
        &mut self,
        client_ids: &[u64],
        result: Result<RemoveResult, RestError>,
        now: DateTime<Utc>,
    ) -> (Vec<ExecReport>, Vec<IoAction>) {
        let mut reports = Vec::new();
        let mut actions = Vec::new();
        for cid in client_ids {
            if let Some(t) = self.tracked.get_mut(cid) {
                t.in_flight = false;
            }
        }
        let settle_watch = self.settle_watch;
        match result {
            Ok(r) => {
                for cid in client_ids {
                    let Some(t) = self.tracked.get_mut(cid) else {
                        continue;
                    };
                    let keys = [
                        t.order_id.clone().unwrap_or_default().to_lowercase(),
                        t.hash.clone(),
                    ];
                    let has =
                        |list: &Vec<String>| keys.iter().any(|k| !k.is_empty() && list.contains(k));
                    if !matches!(t.state, TState::Cancelling | TState::Open) {
                        // 查询已经先确定了状态（成交 / 已终结）：撤单回执不再改它
                        continue;
                    }
                    if has(&r.rejected) {
                        // 还在 removal lock 里：订单仍在簿上。之前查不到的次数（读副本延迟）作废，
                        // 否则再来一次假 404 就会把这张活单当成已撤
                        t.state = TState::Open;
                        t.not_found = 0;
                        reports.push(ExecReport::CancelRejected {
                            market: t.market.clone(),
                            client_id: *cid,
                            reason: "removal_locked".into(),
                            gone: false,
                        });
                    } else if has(&r.removed) {
                        // 已撤。撤单前已撮合的部分可能稍后才结算：观察期内再查
                        t.state = TState::Final;
                        t.final_at = Some(now);
                        t.checks = 0;
                        // 撤单成功说明它刚才还在：之前在簿上时查不到的次数（OPEN 列表、按 hash 查询
                        // 的延迟）不能带过来，否则再来一两次 404 就不看了，撤单前的成交记不上
                        t.not_found = 0;
                        if t.watching(now, settle_watch) {
                            t.schedule(now + Duration::seconds(3), NextAction::Query);
                        }
                        if !t.engine_closed {
                            t.engine_closed = true;
                            reports.push(ExecReport::Cancelled {
                                market: t.market.clone(),
                                client_id: *cid,
                            });
                        }
                    } else if has(&r.noop) || has(&r.invalid) {
                        // noop：已经成交或已经撤了。先按 hash 查清楚：成交的话要等结算，
                        // 在那之前不能告诉引擎“已撤”，否则它会马上在同侧补单
                        if has(&r.noop) {
                            // 交易所认得这张单：之前的 404 是读副本延迟，重新数
                            t.not_found = 0;
                        }
                        t.begin(now);
                        actions.push(Self::query_action(t));
                    } else {
                        t.state = TState::Open;
                        reports.push(ExecReport::CancelRejected {
                            market: t.market.clone(),
                            client_id: *cid,
                            reason: "撤单响应里没有这张单".into(),
                            gone: false,
                        });
                    }
                }
            }
            Err(e)
                if e.status() == Some(401)
                    && client_ids.len() > 1
                    && e.code() != "reauth_failed" =>
            {
                // 官方：一个 id 不属于我们，整批 401。对半拆开重撤，逐步定位坏的那个（以前一次拆成
                // 单个，100 张单要发 100 个撤单请求、占满撤单名额）；拆到单个还 401 时按 hash 查
                let live: Vec<u64> = client_ids
                    .iter()
                    .copied()
                    .filter(|cid| {
                        self.tracked
                            .get(cid)
                            .is_some_and(|t| matches!(t.state, TState::Cancelling | TState::Open))
                    })
                    .collect();
                let (left, right) = live.split_at(live.len().div_ceil(2));
                for half in [left, right] {
                    actions.extend(self.batch_remove(half, now));
                }
            }
            Err(e) if e.status() == Some(401) && e.code() != "reauth_failed" => {
                // 单个也 401（重新登录后仍然）：按 hash 查它是否还存在；查到还在簿上会再撤
                for cid in client_ids {
                    if let Some(t) = self.tracked.get_mut(cid)
                        && matches!(t.state, TState::Cancelling | TState::Open)
                    {
                        t.begin(now);
                        actions.push(Self::query_action(t));
                    }
                }
            }
            Err(e) => {
                for cid in client_ids {
                    if let Some(t) = self.tracked.get_mut(cid)
                        && matches!(t.state, TState::Cancelling | TState::Open)
                    {
                        t.state = TState::Open;
                        reports.push(ExecReport::CancelRejected {
                            market: t.market.clone(),
                            client_id: *cid,
                            reason: e.to_string(),
                            gone: false,
                        });
                    }
                }
            }
        }
        (reports, actions)
    }

    fn apply_venue(
        &mut self,
        cid: u64,
        vo: &VenueOrder,
        now: DateTime<Utc>,
        reports: &mut Vec<ExecReport>,
        actions: &mut Vec<IoAction>,
    ) {
        let settle_watch = self.settle_watch;
        let Some(t) = self.tracked.get_mut(&cid) else {
            return;
        };
        if t.order_id.is_none() && !vo.id.is_empty() {
            t.order_id = Some(vo.id.clone());
        }
        t.not_found = 0;
        // 成交量单位：每张单第一次判定。amount 是 0（字段缺失）时判断不了，先不定——
        // 以前直接当成股数，之后按 USDT 计的成交量就会被当成股数记账
        if t.unit.is_none() && vo.amount > 0 {
            if t.qty.shares == 0 || near(vo.amount, t.qty.shares) {
                t.unit = Some(AmountUnit::Shares);
            } else if t.qty.usdt > 0 && near(vo.amount, t.qty.usdt) {
                info!(market = %t.market, client_id = cid, "交易所订单的 amount 以 USDT 计，成交量按金额换算成股数");
                t.unit = Some(AmountUnit::Usdt);
            } else if !t.faulted {
                t.faulted = true;
                reports.push(ExecReport::Fault {
                    market: t.market.clone(),
                    reason: format!(
                        "订单 {} 的 amount = {} 既不等于股数 {} 也不等于金额 {}：成交量单位无法确定，不能记账，请人工核对",
                        t.hash, vo.amount, t.qty.shares, t.qty.usdt
                    ),
                });
            }
        }
        if t.unit.is_none() && vo.amount_filled > 0 && !t.faulted {
            t.faulted = true;
            reports.push(ExecReport::Fault {
                market: t.market.clone(),
                reason: format!(
                    "订单 {} 有成交（amountFilled = {}），但交易所没给 amount，成交量单位无法确定，不能记账，请人工核对",
                    t.hash, vo.amount_filled
                ),
            });
        }
        // 单位不确定时成交量不记账（上面已经报了 Fault：市场熔断、按单场上限占住额度），
        // 但订单状态照样往下处理——以前在这里直接返回，结果未知的单永远停在“未知”，撤不掉
        if t.unit.is_some() && vo.amount_filled > t.raw_filled {
            let total = t.to_shares(vo.amount_filled);
            t.raw_filled = vo.amount_filled;
            if total > t.filled_wei {
                let delta = total - t.filled_wei;
                t.filled_wei = total;
                reports.push(fill_report(t, delta, vo.amount_filled, now));
                let e = self.expected.entry(t.market.clone()).or_insert((0, 0));
                let d = delta as i128;
                match t.exec {
                    Execution::BuyA => e.0 += d,
                    Execution::SellA => e.0 -= d,
                    Execution::BuyB => e.1 += d,
                    Execution::SellB => e.1 -= d,
                }
            }
        }
        let t = self.tracked.get_mut(&cid).expect("存在");
        match vo.status.as_str() {
            "OPEN" => match t.state {
                TState::Unknown | TState::Placing => {
                    t.state = TState::Open;
                    t.next_check = None;
                    reports.push(ExecReport::Accepted {
                        market: t.market.clone(),
                        client_id: cid,
                        venue_id: vo.id.clone(),
                    });
                    if t.cancel_requested {
                        // 引擎早就要撤：现在知道它在簿上了，撤掉（在途的查询被取代；已有撤单在途
                        // 就等它）
                        t.state = TState::Cancelling;
                        if !Self::remove_in_flight(t) {
                            t.begin(now);
                            actions.push(Self::remove_action(t));
                        }
                    }
                }
                TState::Cancelling if t.cancel_requested && !t.in_flight => {
                    // 撤单之后查到仍在簿上（例如单笔 401）：稍后重撤。已经安排了不晚于这个时间的
                    // 重撤就不动：OPEN 列表每 2 秒来一次，每次都把重撤往后推 2 秒的话永远轮不到
                    let at = now + Duration::seconds(2);
                    if !(t.next_action == NextAction::Remove
                        && t.next_check.is_some_and(|c| c <= at))
                    {
                        t.schedule(at, NextAction::Remove);
                    }
                }
                // Open 正常；Settling / Final 不因为旧数据回退
                _ => {}
            },
            "FILLED" => {
                if t.fully_filled() {
                    if t.state != TState::Final {
                        t.state = TState::Final;
                        t.final_at = Some(now);
                    }
                    t.next_check = None;
                    if !t.engine_closed {
                        // 全部成交：引擎按成交回报已经关单，这里只是兜底（舍入留下的零头）
                        t.engine_closed = true;
                        reports.push(ExecReport::Cancelled {
                            market: t.market.clone(),
                            client_id: cid,
                        });
                    }
                } else {
                    // 已撮合、链上还没结算完：不能关单（关了引擎就会在同侧补单），等 amountFilled
                    if t.state != TState::Settling {
                        t.state = TState::Settling;
                        t.settling_since = Some(now);
                        reports.push(ExecReport::Settling {
                            market: t.market.clone(),
                            client_id: cid,
                        });
                    }
                    let since = t.settling_since.unwrap_or(now);
                    if now - since > settle_watch && !t.faulted {
                        t.faulted = true;
                        reports.push(ExecReport::Fault {
                            market: t.market.clone(),
                            reason: format!(
                                "订单 {} 已撮合 {} 秒仍未结算完（已结算 {:.4} / {:.4} 股），请人工核对",
                                t.hash,
                                (now - since).num_seconds(),
                                t.filled_wei as f64 / WEI as f64,
                                t.qty.shares as f64 / WEI as f64
                            ),
                        });
                    }
                    let wait = if t.faulted { 10 } else { SETTLING_POLL_SECS };
                    t.schedule(now + Duration::seconds(wait), NextAction::Query);
                }
            }
            "CANCELLED" | "EXPIRED" | "INVALIDATED" => {
                if t.state != TState::Final {
                    t.state = TState::Final;
                    t.final_at = Some(now);
                    t.checks = 0;
                }
                if !t.engine_closed {
                    t.engine_closed = true;
                    let early = now - t.created_at <= Duration::seconds(EARLY_CANCEL_SECS);
                    if t.filled_wei == 0 && !t.cancel_requested && early {
                        // 刚接单就被取消、没有成交、我们也没撤：post-only 会成交 / 余额或授权检查失败
                        reports.push(ExecReport::Rejected {
                            market: t.market.clone(),
                            client_id: cid,
                            reason: format!(
                                "venue_{}: 交易所接单后又取消（post-only 会成交，或余额/授权不足）",
                                vo.status.to_lowercase()
                            ),
                        });
                    } else {
                        reports.push(ExecReport::Cancelled {
                            market: t.market.clone(),
                            client_id: cid,
                        });
                    }
                }
                // 撤单前已撮合的部分可能稍后才结算：在观察期内再查几次
                if t.watching(now, settle_watch) {
                    let wait = Duration::seconds(5 * (1 + t.checks.min(6) as i64));
                    t.schedule(now + wait, NextAction::Query);
                } else {
                    t.next_check = None;
                }
            }
            _ => {}
        }
        // 状态没有推进（读到的是延迟副本里旧的 OPEN，或者没见过的状态）：结算中、刚结束、结果
        // 未知、撤单中的单要接着查。调用方已经清掉了 next_check，这里不补的话就再也不会查它：
        // 已撮合的单永远卡在“结算中”（这一侧一直不能挂单，也不会超时报警），晚到的成交漏记
        if t.next_check.is_none() && !t.in_flight {
            match t.state {
                TState::Settling => {
                    let since = t.settling_since.unwrap_or(now);
                    if now - since > settle_watch && !t.faulted {
                        t.faulted = true;
                        reports.push(ExecReport::Fault {
                            market: t.market.clone(),
                            reason: format!(
                                "订单 {} 已撮合 {} 秒仍未结算完（交易所返回 {:?}），请人工核对",
                                t.hash,
                                (now - since).num_seconds(),
                                vo.status
                            ),
                        });
                    }
                    let wait = if t.faulted { 10 } else { SETTLING_POLL_SECS };
                    t.schedule(now + Duration::seconds(wait), NextAction::Query);
                }
                TState::Final if t.watching(now, settle_watch) && !t.fully_filled() => {
                    t.schedule(now + Duration::seconds(5), NextAction::Query);
                }
                TState::Unknown | TState::Placing => {
                    t.schedule(now + Duration::seconds(3), NextAction::Query);
                }
                TState::Cancelling if t.cancel_requested => {
                    t.schedule(now + Duration::seconds(2), NextAction::Remove);
                }
                _ => {}
            }
        }
    }

    /// 定期拉到的 OPEN 列表。
    pub fn on_open_orders(
        &mut self,
        list: &[VenueOrder],
        now: DateTime<Utc>,
    ) -> (Vec<ExecReport>, Vec<IoAction>) {
        let mut reports = Vec::new();
        let mut actions = Vec::new();
        let mut seen = HashSet::new();
        let mut orphans = Vec::new();
        self.orphan_sent
            .retain(|_, t| now - *t < Duration::seconds(ORPHAN_RESEND_SECS * 6));
        for vo in list {
            let cid = vo
                .hash
                .as_ref()
                .and_then(|h| self.by_hash.get(h).copied())
                .or_else(|| {
                    self.tracked
                        .values()
                        .find(|t| t.order_id.as_deref() == Some(vo.id.as_str()))
                        .map(|t| t.client_id)
                });
            match cid {
                Some(cid) => {
                    seen.insert(cid);
                    self.apply_venue(cid, vo, now, &mut reports, &mut actions);
                }
                None if self.tokens.contains_key(&vo.token_id) => {
                    let recent = self
                        .orphan_sent
                        .get(&vo.id)
                        .is_some_and(|t| now - *t < Duration::seconds(ORPHAN_RESEND_SECS));
                    if !recent {
                        self.orphan_sent.insert(vo.id.clone(), now);
                        orphans.push(vo.id.clone());
                    }
                }
                None => {}
            }
        }
        // 应该在簿上、却不在 OPEN 列表里：去查它的终态（成交/取消/过期/作废）
        for t in self.tracked.values_mut() {
            let should_be_open = matches!(t.state, TState::Open | TState::Cancelling);
            if should_be_open
                && !seen.contains(&t.client_id)
                && now - t.created_at > Duration::seconds(OPEN_LIST_GRACE_SECS)
                && t.next_check.is_none()
                && !t.in_flight
            {
                t.schedule(now, NextAction::Query);
            }
        }
        if !orphans.is_empty() {
            warn!(n = orphans.len(), "发现不在本地账本里的挂单，撤掉");
            for chunk in orphans.chunks(REMOVE_BATCH) {
                actions.push(IoAction::RemoveOrphans {
                    ids: chunk.to_vec(),
                });
            }
        }
        (reports, actions)
    }

    pub fn on_order_status(
        &mut self,
        client_id: u64,
        result: Result<Option<VenueOrder>, RestError>,
        now: DateTime<Utc>,
    ) -> (Vec<ExecReport>, Vec<IoAction>) {
        let mut reports = Vec::new();
        let mut actions = Vec::new();
        let settle_watch = self.settle_watch;
        let Some(t) = self.tracked.get_mut(&client_id) else {
            return (reports, actions);
        };
        t.in_flight = false;
        t.checks += 1;
        match result {
            Ok(Some(vo)) => {
                t.errors = 0;
                t.next_check = None;
                self.apply_venue(client_id, &vo, now, &mut reports, &mut actions);
            }
            // 只有交易所明确回 404 才会走到这里（格式不对的 200 是错误，见 PredictRest::order_by_hash）
            Ok(None) => match t.state {
                TState::Unknown | TState::Placing if t.create_pending => {
                    // 下单请求还没有回执：可能还没到交易所，404 不说明任何问题，等回执
                    t.schedule(now + Duration::seconds(5), NextAction::Query);
                }
                TState::Unknown | TState::Placing => {
                    // 要连续几次明确的 404 才当作没下成。不能按查询次数算：超时、5xx 的查询
                    // 什么都没证明，两次超时之后的第一个 404（主从延迟时可能是假的）就会让
                    // 引擎重新下单，原单变成账本外的孤儿
                    t.not_found += 1;
                    if t.not_found >= NOT_FOUND_CONFIRM {
                        let market = t.market.clone();
                        self.forget(client_id);
                        reports.push(ExecReport::Rejected {
                            market,
                            client_id,
                            reason: "unknown_place_not_found: 下单结果未知，多次按 hash 查询都不存在，视为未下单".into(),
                        });
                    } else {
                        t.schedule(now + Duration::seconds(3), NextAction::Query);
                    }
                }
                // 已结束的单查不到了：观察期内也要连续几次才放手。撤单前已撮合的部分靠后面的
                // 查询来记成交，单次假 404 就不看的话，这笔成交只能等余额核对报警
                TState::Final => {
                    t.not_found += 1;
                    if t.not_found >= NOT_FOUND_CONFIRM || !t.watching(now, settle_watch) {
                        self.forget(client_id);
                    } else {
                        t.schedule(now + Duration::seconds(5), NextAction::Query);
                    }
                }
                TState::Settling => {
                    t.not_found += 1;
                    if t.not_found >= 5 && !t.faulted {
                        t.faulted = true;
                        reports.push(ExecReport::Fault {
                            market: t.market.clone(),
                            reason: format!(
                                "已撮合待结算的订单 {} 按 hash 查不到了，请人工核对成交",
                                t.hash
                            ),
                        });
                    }
                    t.schedule(now + Duration::seconds(5), NextAction::Query);
                }
                TState::Open | TState::Cancelling => {
                    // 应在簿上的单查不到：连续几次才当作已不存在
                    t.not_found += 1;
                    if t.not_found >= NOT_FOUND_CONFIRM {
                        t.state = TState::Final;
                        t.final_at = Some(now);
                        t.next_check = None;
                        if !t.engine_closed {
                            t.engine_closed = true;
                            reports.push(ExecReport::Cancelled {
                                market: t.market.clone(),
                                client_id,
                            });
                        }
                    } else {
                        t.schedule(now + Duration::seconds(2), NextAction::Query);
                    }
                }
            },
            Err(e) => {
                t.errors += 1;
                debug!(client_id, errors = t.errors, "按 hash 查单失败：{e}");
                if t.state == TState::Final && !t.watching(now, settle_watch) {
                    // 观察期已过：不再查，交给 on_tick 清理
                    t.next_check = None;
                } else {
                    let wait = (5_i64 << t.errors.saturating_sub(1).min(4)).min(60);
                    t.schedule(now + Duration::seconds(wait), NextAction::Query);
                }
            }
        }
        (reports, actions)
    }

    /// 定时：到期的查询 / 重撤、在途请求的兜底、观察期结束的清理。
    /// 这张单当前的请求号（见 `Tracked::op`）。
    pub fn op_of(&self, client_id: u64) -> Option<u64> {
        self.tracked.get(&client_id).map(|t| t.op)
    }

    /// 回执是不是这张单最近一次请求的（不是超时后被新请求取代的旧请求）。
    pub fn is_current(&self, client_id: u64, op: u64) -> bool {
        self.op_of(client_id) == Some(op)
    }

    /// 一批撤单回执里，还是各自最近一次请求的那些单。
    pub fn current_ids(&self, client_ids: &[u64], ops: &[u64]) -> Vec<u64> {
        client_ids
            .iter()
            .zip(ops)
            .filter(|(c, op)| self.is_current(**c, **op))
            .map(|(c, _)| *c)
            .collect()
    }

    pub fn on_tick(&mut self, now: DateTime<Utc>) -> Vec<IoAction> {
        let mut out = Vec::new();
        let mut drop_ids = Vec::new();
        for t in self.tracked.values_mut() {
            // 下单请求一直没有结果（发请求的任务异常退出）：当作结果未知，按 hash 去查，
            // 不能永远停在“下单中”（这一侧一直不能挂单）
            if t.state == TState::Placing
                && !t.in_flight
                && now - t.created_at > Duration::seconds(PLACING_TIMEOUT_SECS)
            {
                warn!(market = %t.market, client_id = t.client_id, "下单请求超过 {PLACING_TIMEOUT_SECS} 秒没有结果，按 hash 查询");
                t.state = TState::Unknown;
                t.schedule(now, NextAction::Query);
            }
            if t.in_flight
                && t.in_flight_since
                    .is_some_and(|s| now - s > Duration::seconds(IN_FLIGHT_TIMEOUT_SECS))
            {
                t.in_flight = false;
                if !(t.state == TState::Final && !t.watching(now, self.settle_watch)) {
                    t.schedule(now, NextAction::Query);
                }
            }
            if t.state == TState::Final
                && t.next_check.is_none()
                && !t.in_flight
                && !t.watching(now, self.settle_watch)
            {
                drop_ids.push(t.client_id);
                continue;
            }
            // 到时间的重撤不等在途的查询（查询可能在等读接口限流）；在途的是撤单就等它
            let due = t.next_check.is_some_and(|c| c <= now);
            let may_go =
                !t.in_flight || (t.next_action == NextAction::Remove && !t.in_flight_remove);
            if due && may_go {
                let action = t.next_action;
                t.begin(now);
                out.push(match action {
                    NextAction::Query => Self::query_action(t),
                    NextAction::Remove => Self::remove_action(t),
                });
            }
        }
        for id in drop_ids {
            self.forget(id);
        }
        out
    }

    pub fn set_baseline(&mut self, market: &str, a: u128, b: u128) {
        self.expected
            .insert(market.to_string(), (a as i128, b as i128));
    }

    /// 链上余额核对：连续 3 次与“基线 + 已回报成交”对不上 → 返回熔断原因（只返回一次）。
    pub fn on_balances(&mut self, market: &str, block: u64, a: u128, b: u128) -> Option<String> {
        if self
            .last_block
            .get(market)
            .is_some_and(|last| block <= *last)
        {
            // 节点落后或卡在同一个区块：旧数据，不参与核对
            return None;
        }
        self.last_block.insert(market.to_string(), block);
        let Some(&(ea, eb)) = self.expected.get(market) else {
            self.set_baseline(market, a, b);
            return None;
        };
        let tol = (BALANCE_TOLERANCE * WEI as f64) as i128;
        let off = (a as i128 - ea).abs() > tol || (b as i128 - eb).abs() > tol;
        let n = self.mismatch.entry(market.to_string()).or_insert(0);
        if !off {
            *n = 0;
            return None;
        }
        *n += 1;
        if *n >= 3 && self.guard_halted.insert(market.to_string()) {
            return Some(format!(
                "链上持仓与账本对不上：A {:.4} vs 预期 {:.4}，B {:.4} vs 预期 {:.4}（手动交易/合并/赎回？）",
                a as f64 / WEI as f64,
                ea as f64 / WEI as f64,
                b as f64 / WEI as f64,
                eb as f64 / WEI as f64
            ));
        }
        None
    }
}

// ───────────────────────── 执行器（I/O）─────────────────────────

enum Internal {
    Placed {
        client_id: u64,
        result: Result<CreateResult, RestError>,
    },
    Removed {
        client_ids: Vec<u64>,
        /// 每张单发请求时的请求号（见 `Tracked::op`）
        ops: Vec<u64>,
        result: Result<RemoveResult, RestError>,
    },
    OpenOrders(Result<Vec<VenueOrder>, RestError>),
    OrderStatus {
        client_id: u64,
        op: u64,
        result: Result<Option<VenueOrder>, RestError>,
    },
    Balances {
        market: MarketId,
        block: u64,
        a: u128,
        b: u128,
    },
}

pub struct PredictExecutor {
    /// 停用市场的 token → 市场 id（启动时一起清遗留挂单）
    disabled_tokens: HashMap<String, MarketId>,
    rest: Arc<PredictRest>,
    wallet: Arc<Wallet>,
    maker: Address,
    chain_id: u64,
    contracts: Contracts,
    usdt: String,
    markets: HashMap<MarketId, PredictMarket>,
    opts: BodyOptions,
    nonce: u64,
    cfg: PredictConfig,
    dry_run: bool,
    state: ExecState,
}

impl PredictExecutor {
    pub fn new(cfg: &PredictConfig, markets: Vec<PredictMarket>, dry_run: bool) -> Result<Self> {
        let wallet = Arc::new(Wallet::from_env(&cfg.private_key_env)?);
        let maker = if cfg.maker_address.is_empty() {
            wallet.address
        } else {
            parse_address(&cfg.maker_address)?
        };
        if maker != wallet.address {
            bail!(
                "maker 地址与私钥地址不同：当前只支持 EOA 签名（signatureType = 0），Predict 智能账户需要另外实现"
            );
        }
        let contracts =
            contracts(cfg.chain_id).ok_or_else(|| anyhow!("不支持的 chain_id {}", cfg.chain_id))?;
        let usdt = if cfg.usdt_address.is_empty() {
            contracts.usdt.to_string()
        } else {
            cfg.usdt_address.clone()
        };
        let state = ExecState::new(&markets, cfg.settle_watch);
        Ok(Self {
            disabled_tokens: HashMap::new(),
            rest: Arc::new(PredictRest::new(cfg.clone(), Some(wallet.clone()))?),
            wallet,
            maker,
            chain_id: cfg.chain_id,
            contracts,
            usdt,
            markets: markets.into_iter().map(|m| (m.id.clone(), m)).collect(),
            opts: BodyOptions::from_config(cfg),
            nonce: cfg.nonce,
            cfg: cfg.clone(),
            dry_run,
            state,
        })
    }

    pub fn rest(&self) -> Arc<PredictRest> {
        self.rest.clone()
    }

    /// 钱包有没有把 USDT 授权给各市场用的交易合约（官方：没有授权，交易所会拒单；授权每个合约
    /// 做一次、付 BNB 手续费，程序不替你做）。返回没授权的问题说明（空 = 都授权了）。
    async fn usdt_allowance_problems(&self) -> Result<Vec<String>> {
        let mut by_spender: BTreeMap<&'static str, Vec<MarketId>> = BTreeMap::new();
        for (id, m) in &self.markets {
            by_spender
                .entry(self.contracts.exchange(m.neg_risk, m.yield_bearing))
                .or_default()
                .push(id.clone());
        }
        let mut problems = Vec::new();
        for (spender, ids) in by_spender {
            let allowance = self
                .rest
                .erc20_allowance(&self.usdt, &self.maker, &parse_address(spender)?)
                .await
                .context("读取 USDT 授权额度失败")?;
            if allowance == 0 {
                problems.push(format!(
                    "钱包 {} 还没有把 USDT 授权给 Predict 交易合约 {spender}（{} 用这个合约）：买单会全部被交易所拒掉。\
                     请用这个钱包在 Predict 网页上完成交易授权，或用官方 SDK 的 setApprovals()（每个合约一笔 BNB 手续费）",
                    address_hex(&self.maker),
                    ids.join("、")
                ));
            } else {
                info!(
                    spender,
                    allowance_usdt = allowance as f64 / WEI as f64,
                    "USDT 已授权给交易合约"
                );
            }
        }
        Ok(problems)
    }

    /// 停用市场的 token（见 `AppConfig::disabled_predict_tokens`）：启动时这些 token 上的遗留挂单
    /// 也一起撤掉、一起复查。
    pub fn with_disabled_tokens(mut self, tokens: HashMap<String, MarketId>) -> Self {
        self.disabled_tokens = tokens;
        self
    }

    pub fn build_order(
        &self,
        m: &PredictMarket,
        exec: Execution,
        quote_price: f64,
        size: f64,
        expires_at: DateTime<Utc>,
    ) -> Result<(Value, String, OrderQty)> {
        let token_price = exec.token_price(quote_price);
        let price_wei = price_to_wei(token_price, m.tick)?;
        // 数量最多 5 位有效数字（与 SDK 一致）：先自己向下取整，宁可少挂一点，
        // 也不要每次都因为“会被截断”被拒、然后无限重试
        let qty_wei = retain_significant_digits(shares_to_wei(size), 5);
        let amounts = limit_amounts(exec.is_buy(), price_wei, qty_wei)?;
        if amounts.price_per_share != price_wei {
            bail!("价格 {token_price} 超过 3 位有效数字，会被截断，拒绝下单");
        }
        if amounts.quantity != qty_wei {
            bail!("数量 {size} 超过 5 位有效数字，会被截断，拒绝下单");
        }
        let order = OrderData {
            salt: new_salt(),
            maker: self.maker,
            signer: self.wallet.address,
            taker: [0u8; 20],
            token_id: if exec.trades_a() {
                m.token_a.clone()
            } else {
                m.token_b.clone()
            },
            maker_amount: amounts.maker_amount,
            taker_amount: amounts.taker_amount,
            expiration: expires_at.timestamp().max(0) as u64,
            nonce: self.nonce,
            fee_rate_bps: m.fee_rate_bps,
            side: if exec.is_buy() { 0 } else { 1 },
            signature_type: 0,
        };
        let exchange = parse_address(self.contracts.exchange(m.neg_risk, m.yield_bearing))?;
        let qty = OrderQty {
            shares: amounts.quantity,
            usdt: if exec.is_buy() {
                amounts.maker_amount
            } else {
                amounts.taker_amount
            },
        };
        let (body, hash) = signed_order_body(
            &self.wallet,
            self.chain_id,
            &exchange,
            &order,
            amounts.price_per_share,
            &self.opts,
        )?;
        Ok((body, hash, qty))
    }

    /// 在指定区块读这场的 A、B 持仓（同一区块，避免两次读取跨区块）。
    async fn read_balances_at(
        rest: &PredictRest,
        contracts: &Contracts,
        maker: &Address,
        m: &PredictMarket,
        block: u64,
    ) -> Result<(u64, u128, u128)> {
        let ct = contracts.conditional_tokens(m.neg_risk, m.yield_bearing);
        let a = rest
            .erc1155_balance_at(ct, maker, &m.token_a, block)
            .await?;
        let b = rest
            .erc1155_balance_at(ct, maker, &m.token_b, block)
            .await?;
        Ok((block, a, b))
    }

    /// 读某个市场在最新区块的 A/B 余额。
    async fn read_balances(
        rest: &PredictRest,
        contracts: &Contracts,
        maker: &Address,
        m: &PredictMarket,
    ) -> Result<(u64, u128, u128)> {
        let block = rest.block_number().await?;
        Self::read_balances_at(rest, contracts, maker, m, block).await
    }

    /// 启动对账（实盘，非 dry-run）：登录、核对市场信息、撤掉遗留挂单、恢复持仓与资金。
    /// 任何一步失败都返回错误，主程序应以非零退出码退出。
    pub async fn startup(&mut self, ev_tx: &mpsc::UnboundedSender<Event>) -> Result<()> {
        if self.dry_run {
            // dry-run：只做只读的市场核对（token、名字、订单簿方向、费率、精度），失败只告警
            let ids: Vec<MarketId> = self.markets.keys().cloned().collect();
            for id in &ids {
                let m = self.markets.get_mut(id).expect("存在");
                match self.rest.market(&m.market_id).await {
                    Ok(meta) => match m.apply_meta(&meta) {
                        Ok(()) => {
                            info!(market = %id, book_outcome = ?m.book_outcome, fee_rate_bps = m.fee_rate_bps, "[dry-run] Predict 市场核对通过")
                        }
                        Err(e) => error!(market = %id, "[dry-run] Predict 市场核对不通过：{e:#}"),
                    },
                    Err(e) => {
                        warn!(market = %id, "[dry-run] 读取 Predict 市场信息失败（离线？）：{e}")
                    }
                }
            }
            // 授权情况也查一下（只读）：实盘启动时没授权会拒绝启动
            match self.usdt_allowance_problems().await {
                Ok(problems) => {
                    for p in problems {
                        error!("[dry-run] {p}（实盘会拒绝启动）");
                    }
                }
                Err(e) => warn!("[dry-run] 读取 USDT 授权额度失败：{e:#}"),
            }
            return Ok(());
        }
        // RPC 必须和签名用的链一致：测试网配置却读主网余额（或反过来），持仓核对全错
        let rpc_chain = self
            .rest
            .chain_id()
            .await
            .context("读取 RPC 节点的 eth_chainId 失败")?;
        if rpc_chain != self.chain_id {
            bail!(
                "RPC 节点在链 {rpc_chain} 上，但配置的 chain_id 是 {}：请检查 predict.rpc_url / chain_id",
                self.chain_id
            );
        }
        if self.cfg.use_jwt {
            self.rest.authenticate().await.context("Predict 登录失败")?;
        }
        let ids: Vec<MarketId> = self.markets.keys().cloned().collect();
        for id in &ids {
            let m = self.markets.get_mut(id).expect("存在");
            let meta = self
                .rest
                .market(&m.market_id)
                .await
                .map_err(|e| anyhow!("{id}: 读取 Predict 市场信息失败：{e}"))?;
            m.apply_meta(&meta)?;
            let (ok, reason) = tradable(&meta, self.opts.post_only);
            info!(market = %id, book_outcome = ?m.book_outcome, fee_rate_bps = m.fee_rate_bps, neg_risk = m.neg_risk, "Predict 市场核对通过（{reason}）");
            let _ = ev_tx.send(Event::VenueStatus {
                market: id.clone(),
                tradable: ok,
                reason,
            });
        }
        // USDT 没授权给交易合约：每张单都会被拒，不启动
        let problems = self.usdt_allowance_problems().await?;
        if !problems.is_empty() {
            bail!("{}", problems.join("；"));
        }
        // 遗留挂单：上次运行崩溃/被杀留下的单，一律撤掉
        let open = self
            .rest
            .open_orders()
            .await
            .map_err(|e| anyhow!("读取 Predict 挂单失败：{e}"))?;
        // 停用市场的 token 也算：它们不报价、不记账，遗留挂单成交了没人知道
        let watched = merged_tokens(&self.state.tokens, &self.disabled_tokens);
        let leftovers = startup_leftovers(&open, &watched);
        if !leftovers.is_empty() {
            let on_disabled = startup_leftovers(&open, &self.disabled_tokens).len();
            warn!(
                n = leftovers.len(),
                on_disabled, "发现上次运行遗留的挂单（含停用市场上的），先全部撤掉"
            );
            let r = self
                .rest
                .remove_orders_split(&leftovers, None)
                .await
                .map_err(|e| anyhow!("撤销遗留挂单失败：{e}"))?;
            if !r.rejected.is_empty() {
                bail!(
                    "有 {} 张遗留挂单暂时撤不掉（removal lock），请稍后重启",
                    r.rejected.len()
                );
            }
            // 撤单前可能已经撮合、还没结算：等一会儿再读链上持仓，否则持仓会偏小、之后被余额核对误判
            info!(
                removed = r.removed.len(),
                noop = r.noop.len(),
                invalid = r.invalid.len(),
                "遗留挂单已撤，等 {STARTUP_SETTLE_SECS} 秒让撤单前的成交结算完再读持仓"
            );
            tokio::time::sleep(std::time::Duration::from_secs(STARTUP_SETTLE_SECS)).await;
            // 再读一次，确认真的清干净了。撤单返回 401 的 id（记在 invalid 里）并没有被撤掉；
            // 带着它们启动的话，这些单不在本地账本里：成交了没人记账，也不计入风控
            ensure_no_leftovers(&self.rest, &watched, r.invalid.len()).await?;
        } else {
            // 没有遗留挂单也要等：停机前已撮合、还在结算的单不在 OPEN 列表里，立刻读余额的话
            // 持仓偏小（成交还没到账），之后到账时会被余额核对当成“对不上”而熔断
            info!("等 {STARTUP_SETTLE_SECS} 秒让停机前已撮合的成交结算完再读持仓");
            tokio::time::sleep(std::time::Duration::from_secs(STARTUP_SETTLE_SECS)).await;
        }
        // 持仓：链上余额为准，成本用 Predict 的平均买入价
        for id in &ids {
            let m = self.markets[id].clone();
            let (_, a, b) =
                Self::read_balances(&self.rest, &self.contracts, &self.maker, &m).await?;
            self.state.set_baseline(id, a, b);
            if a == 0 && b == 0 {
                // 空仓也发：引擎要和重启前的记录对账（记录里有持仓 = 停机期间被卖掉了）
                let _ = ev_tx.send(Event::PositionSync {
                    market: id.clone(),
                    a: 0.0,
                    b: 0.0,
                    cost_a: 0.0,
                    cost_b: 0.0,
                });
                continue;
            }
            // 平均价只有在 Predict 记的持仓数量和链上一致时才是这批持仓的成本：它的持仓索引
            // 落后（刚成交、刚卖出）时，拿旧均价乘新数量会把成本算错。对不上就等几秒再读
            let mut costs = (None, None);
            for attempt in 0..POSITION_READ_ATTEMPTS {
                if attempt > 0 {
                    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                }
                let pos = self
                    .rest
                    .positions(&m.market_id)
                    .await
                    .map_err(|e| anyhow!("{id}: 读取持仓失败：{e}"))?;
                costs = (
                    position_cost(&pos, &m.token_a, a),
                    position_cost(&pos, &m.token_b, b),
                );
                if costs.0.is_some() && costs.1.is_some() {
                    break;
                }
            }
            match costs {
                (Some(ca), Some(cb)) => {
                    let _ = ev_tx.send(Event::PositionSync {
                        market: id.clone(),
                        a: a as f64 / WEI as f64,
                        b: b as f64 / WEI as f64,
                        cost_a: ca,
                        cost_b: cb,
                    });
                }
                _ => {
                    let _ = ev_tx.send(Event::Halt {
                        market: Some(id.clone()),
                        unknown_exposure: true,
                        reason: format!(
                            "链上有持仓（A {:.2} / B {:.2}），但 Predict 记的持仓数量和链上对不上或没有平均成本，\
                             无法计算风险。过一会儿重启程序再试；一直这样请人工处理",
                            a as f64 / WEI as f64,
                            b as f64 / WEI as f64
                        ),
                    });
                }
            }
        }
        let usdt = self
            .rest
            .erc20_balance(&self.usdt, &self.maker)
            .await
            .context("读取 USDT 余额失败")?;
        let _ = ev_tx.send(Event::Collateral {
            usdt: usdt as f64 / WEI as f64,
        });
        Ok(())
    }

    /// 处理一条引擎命令。
    fn on_command(
        &mut self,
        cmd: VenueCommand,
        itx: &mpsc::UnboundedSender<Internal>,
        place_permits: &Arc<Semaphore>,
    ) -> (Vec<ExecReport>, Vec<IoAction>) {
        let now = Utc::now();
        match cmd {
            VenueCommand::Place {
                market,
                client_id,
                exec,
                price,
                size,
                expires_at,
                ..
            } => {
                let built = match self.markets.get(&market) {
                    None => Err(anyhow!("该市场没有 predict 配置")),
                    Some(m) => self.build_order(m, exec, price, size, expires_at),
                };
                match built {
                    Err(e) => (
                        vec![ExecReport::Rejected {
                            market,
                            client_id,
                            reason: format!("build_order_failed: {e:#}"),
                        }],
                        vec![],
                    ),
                    Ok(_) if !self.dry_run && self.rest.place_wait().is_some() => {
                        // 限流额度快用完：把剩下的额度留给撤单
                        (
                            vec![ExecReport::Rejected {
                                market,
                                client_id,
                                reason: "rate_limit_low: 限流额度不足，暂缓下单".into(),
                            }],
                            vec![],
                        )
                    }
                    Ok((body, hash, qty)) => {
                        self.state.track(
                            client_id,
                            market.clone(),
                            exec,
                            price,
                            hash.clone(),
                            qty,
                            now,
                        );
                        if self.dry_run {
                            info!(market = %market, client_id, "[dry-run] 下单请求体（签名已打码）: {}", redact_body(&body));
                            let _ = itx.send(Internal::Placed {
                                client_id,
                                result: Ok(CreateResult {
                                    order_id: hash.clone(),
                                    order_hash: hash,
                                }),
                            });
                        } else {
                            let rest = self.rest.clone();
                            let itx = itx.clone();
                            let permits = place_permits.clone();
                            tokio::spawn(async move {
                                // 任务异常结束（panic）时也回一个“结果未知”，见 PlaceReply
                                let reply = PlaceReply {
                                    itx,
                                    client_id,
                                    sent: false,
                                };
                                let _p = permits.acquire_owned().await;
                                let result = rest.create_order(&body).await;
                                reply.send(result);
                            });
                        }
                        (vec![], vec![])
                    }
                }
            }
            VenueCommand::Cancel { market, client_id } => {
                self.state.on_cancel(client_id, &market, now)
            }
            VenueCommand::CancelAll { market } => {
                (vec![], self.state.on_cancel_all(market.as_deref(), now))
            }
        }
    }

    fn spawn_io(
        &self,
        a: IoAction,
        itx: &mpsc::UnboundedSender<Internal>,
        cancel_permits: &Arc<Semaphore>,
        read_permits: &Arc<Semaphore>,
    ) {
        let ops_of = |ids: &[u64]| -> Vec<u64> {
            ids.iter()
                .map(|c| self.state.op_of(*c).unwrap_or(0))
                .collect()
        };
        if self.dry_run {
            match a {
                IoAction::RemoveIds { client_ids, ids } => {
                    info!(?ids, "[dry-run] 撤单");
                    let ops = ops_of(&client_ids);
                    let _ = itx.send(Internal::Removed {
                        client_ids,
                        ops,
                        result: Ok(RemoveResult {
                            removed: ids,
                            ..Default::default()
                        }),
                    });
                }
                IoAction::RemoveHashes { client_ids, hashes } => {
                    info!(?hashes, "[dry-run] 撤单");
                    let ops = ops_of(&client_ids);
                    let _ = itx.send(Internal::Removed {
                        client_ids,
                        ops,
                        result: Ok(RemoveResult {
                            removed: hashes,
                            ..Default::default()
                        }),
                    });
                }
                // dry-run 没有真实订单：查单一律“不存在”，观察期的单就此清理
                IoAction::QueryHash { client_id, .. } => {
                    let _ = itx.send(Internal::OrderStatus {
                        client_id,
                        op: self.state.op_of(client_id).unwrap_or(0),
                        result: Ok(None),
                    });
                }
                IoAction::RemoveOrphans { .. } => {}
            }
            return;
        }
        let rest = self.rest.clone();
        let itx = itx.clone();
        match a {
            IoAction::RemoveIds { client_ids, ids } => {
                let permits = cancel_permits.clone();
                let ops = ops_of(&client_ids);
                tokio::spawn(async move {
                    let result = remove_paced(&rest, &permits, false, &ids).await;
                    let _ = itx.send(Internal::Removed {
                        client_ids,
                        ops,
                        result,
                    });
                });
            }
            IoAction::RemoveHashes { client_ids, hashes } => {
                let permits = cancel_permits.clone();
                let ops = ops_of(&client_ids);
                tokio::spawn(async move {
                    let result = remove_paced(&rest, &permits, true, &hashes).await;
                    let _ = itx.send(Internal::Removed {
                        client_ids,
                        ops,
                        result,
                    });
                });
            }
            IoAction::RemoveOrphans { ids } => {
                let permits = cancel_permits.clone();
                tokio::spawn(async move {
                    // 不在账本里的单：可能混着别的账户的 id，整批 401 时二分定位
                    match rest.remove_orders_split(&ids, Some(&permits)).await {
                        Ok(r) => info!(
                            removed = r.removed.len(),
                            noop = r.noop.len(),
                            rejected = r.rejected.len(),
                            invalid = r.invalid.len(),
                            "已撤销账本外的挂单"
                        ),
                        Err(e) => error!("撤销账本外的挂单失败：{e}"),
                    }
                });
            }
            IoAction::QueryHash { client_id, hash } => {
                let permits = read_permits.clone();
                let op = self.state.op_of(client_id).unwrap_or(0);
                tokio::spawn(async move {
                    let _p = permits.acquire_owned().await;
                    let result = rest.order_by_hash(&hash).await;
                    let _ = itx.send(Internal::OrderStatus {
                        client_id,
                        op,
                        result,
                    });
                });
            }
        }
    }

    fn spawn_pollers(
        &self,
        ev_tx: &mpsc::UnboundedSender<Event>,
        itx: &mpsc::UnboundedSender<Internal>,
    ) {
        let every = |d: Duration| {
            let mut i = tokio::time::interval(
                d.to_std()
                    .unwrap_or_default()
                    .max(std::time::Duration::from_millis(500)),
            );
            i.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            i
        };
        let active = |m: &PredictMarket| Utc::now() < m.start + Duration::hours(1);
        // 自家盘口：每个市场一个独立的轮询任务（错开起点）。一个市场的请求卡住或超时，
        // 不会拖慢其它市场的盘口更新（以前一轮 join_all 要等最慢的那个）。
        {
            let period = self
                .cfg
                .book_poll_every
                .to_std()
                .unwrap_or_default()
                .max(std::time::Duration::from_millis(500));
            let markets: Vec<PredictMarket> = self.markets.values().cloned().collect();
            let n = markets.len().max(1) as u32;
            for (i, m) in markets.into_iter().enumerate() {
                let rest = self.rest.clone();
                let ev_tx = ev_tx.clone();
                let offset = period / n * i as u32;
                spawn_watched("拉取 Predict 盘口", ev_tx.clone(), async move {
                    let mut tick =
                        tokio::time::interval_at(tokio::time::Instant::now() + offset, period);
                    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                    let mut last_err: Option<DateTime<Utc>> = None;
                    loop {
                        tick.tick().await;
                        if !active(&m) {
                            debug!(market = %m.id, "比赛已开始超过 1 小时，停止拉取盘口");
                            return;
                        }
                        match rest.orderbook(&m.market_id, Utc::now()).await {
                            Ok(book) => {
                                let book = match m.book_outcome {
                                    BookOutcome::A => book,
                                    BookOutcome::B => book.complement(),
                                };
                                if ev_tx
                                    .send(Event::VenueBook {
                                        market: m.id.clone(),
                                        book,
                                    })
                                    .is_err()
                                {
                                    return;
                                }
                            }
                            Err(e) => {
                                // 每个市场每分钟最多告警一次
                                let now = Utc::now();
                                if last_err.is_none_or(|t| now - t > Duration::minutes(1)) {
                                    last_err = Some(now);
                                    warn!(market = %m.id, "拉取 Predict 盘口失败：{e}");
                                }
                            }
                        }
                    }
                });
            }
        }
        // 市场状态
        {
            let rest = self.rest.clone();
            let markets: Vec<PredictMarket> = self.markets.values().cloned().collect();
            let ev_tx = ev_tx.clone();
            let post_only = self.opts.post_only;
            let mut tick = every(self.cfg.market_poll_every);
            spawn_watched("读取市场状态", ev_tx.clone(), async move {
                let mut health: HashMap<MarketId, PollHealth> = HashMap::new();
                loop {
                    tick.tick().await;
                    for m in markets.iter().filter(|m| active(m)) {
                        let h = health.entry(m.id.clone()).or_default();
                        match rest.market(&m.market_id).await {
                            Ok(v) => {
                                h.ok(&format!("{} 读取市场状态", m.id));
                                let (tradable, reason) = tradable(&v, post_only);
                                if ev_tx
                                    .send(Event::VenueStatus {
                                        market: m.id.clone(),
                                        tradable,
                                        reason,
                                    })
                                    .is_err()
                                {
                                    return;
                                }
                            }
                            Err(e) => h.failed(&format!("{} 读取市场状态", m.id), &e),
                        }
                    }
                }
            });
        }
        if self.dry_run {
            return; // dry-run 只拉公开行情（盘口、市场状态），不碰钱包相关接口
        }
        // 自己的 OPEN 订单（成交量、被交易所取消、账本外挂单）
        {
            let rest = self.rest.clone();
            let itx = itx.clone();
            let mut tick = every(self.cfg.orders_poll_every);
            spawn_watched("拉取自己的挂单", ev_tx.clone(), async move {
                loop {
                    tick.tick().await;
                    if itx
                        .send(Internal::OpenOrders(rest.open_orders().await))
                        .is_err()
                    {
                        return;
                    }
                }
            });
        }
        // 链上余额核对 + USDT 余额
        {
            let rest = self.rest.clone();
            let markets: Vec<PredictMarket> = self.markets.values().cloned().collect();
            let ev_tx = ev_tx.clone();
            let itx = itx.clone();
            let contracts = self.contracts;
            let maker = self.maker;
            let usdt = self.usdt.clone();
            let mut tick = every(self.cfg.balance_poll_every);
            let watch_tx = ev_tx.clone();
            spawn_watched("链上余额核对", watch_tx, async move {
                let mut health: HashMap<MarketId, PollHealth> = HashMap::new();
                let mut usdt_health = PollHealth::default();
                let mut block_health = PollHealth::default();
                let mut last_block: Option<u64> = None;
                loop {
                    tick.tick().await;
                    // 每轮只读一次区块号，所有持仓和 USDT 余额都在这个区块上读：读数彼此一致，
                    // 请求也少（以前每场一次）。区块号比上一轮还小说明这次连到了落后的节点：
                    // 整轮跳过——它的余额还没算上刚结算的成交，会把引擎刚扣掉的 USDT 加回去
                    let block = match rest.block_number().await {
                        Ok(b) => {
                            block_health.ok("读取区块号");
                            b
                        }
                        Err(e) => {
                            block_health.failed("读取区块号", &format!("{e:#}"));
                            continue;
                        }
                    };
                    if !block_advanced(&mut last_block, block) {
                        debug!(block, last = ?last_block, "RPC 节点落后于上一轮，跳过这一轮余额读取");
                        continue;
                    }
                    for m in markets
                        .iter()
                        .filter(|m| Utc::now() < m.start + Duration::hours(3))
                    {
                        let h = health.entry(m.id.clone()).or_default();
                        match Self::read_balances_at(&rest, &contracts, &maker, m, block).await {
                            Ok((block, a, b)) => {
                                h.ok(&format!("{} 读取链上持仓", m.id));
                                if itx
                                    .send(Internal::Balances {
                                        market: m.id.clone(),
                                        block,
                                        a,
                                        b,
                                    })
                                    .is_err()
                                {
                                    return;
                                }
                            }
                            Err(e) => {
                                h.failed(&format!("{} 读取链上持仓", m.id), &format!("{e:#}"))
                            }
                        }
                    }
                    match rest.erc20_balance_at(&usdt, &maker, block).await {
                        Ok(v) => {
                            usdt_health.ok("读取 USDT 余额");
                            let _ = ev_tx.send(Event::Collateral {
                                usdt: v as f64 / WEI as f64,
                            });
                        }
                        Err(e) => usdt_health.failed("读取 USDT 余额", &format!("{e:#}")),
                    }
                }
            });
        }
        // JWT 续期（有效期 24 小时）
        if self.cfg.use_jwt {
            let rest = self.rest.clone();
            let every_ok = self
                .cfg
                .jwt_refresh_every
                .to_std()
                .unwrap_or(std::time::Duration::from_secs(20 * 3600));
            tokio::spawn(async move {
                tokio::time::sleep(every_ok).await;
                let mut failures: u32 = 0;
                loop {
                    let wait = match rest.refresh_jwt().await {
                        Ok(()) => {
                            failures = 0;
                            every_ok
                        }
                        Err(e) => {
                            failures += 1;
                            // 失败了不能再等 20 小时（JWT 只有 24 小时）：30 秒起翻倍重试，最长 10 分钟
                            let w = std::time::Duration::from_secs(
                                (30u64 << failures.saturating_sub(1).min(5)).min(600),
                            );
                            error!(failures, "JWT 续期失败，{}s 后重试：{e:#}", w.as_secs());
                            w
                        }
                    };
                    tokio::time::sleep(wait).await;
                }
            });
        }
    }

    /// 主循环：处理引擎命令和异步回执。所有网络请求都在独立任务里，慢请求不会卡住撤单；
    /// 下单和撤单用不同的并发额度，撤单永远不用排在下单后面。
    pub async fn run(
        mut self,
        mut cmd_rx: mpsc::UnboundedReceiver<VenueCommand>,
        ev_tx: mpsc::UnboundedSender<Event>,
    ) {
        let (itx, mut irx) = mpsc::unbounded_channel::<Internal>();
        let place_permits = Arc::new(Semaphore::new(self.cfg.place_concurrency.max(1)));
        let cancel_permits = Arc::new(Semaphore::new(self.cfg.cancel_concurrency.max(1)));
        let read_permits = Arc::new(Semaphore::new(4));
        self.spawn_pollers(&ev_tx, &itx);
        let mut open_orders_health = OpenOrdersHealth::new(Utc::now());
        let mut tick = tokio::time::interval(std::time::Duration::from_secs(1));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let send = |r: ExecReport| {
            let _ = ev_tx.send(Event::Exec(r));
        };
        loop {
            // 引擎的命令（尤其撤单）优先，其次定时器，最后才是 I/O 回执：
            // 回执再多也不能把撤单和定时检查挤在后面
            let (reports, actions): (Vec<ExecReport>, Vec<IoAction>) = tokio::select! {
                biased;
                cmd = cmd_rx.recv() => match cmd {
                    None => break,
                    Some(cmd) => self.on_command(cmd, &itx, &place_permits),
                },
                _ = tick.tick() => (vec![], self.state.on_tick(Utc::now())),
                Some(msg) = irx.recv() => {
                    let now = Utc::now();
                    match msg {
                        Internal::Placed { client_id, result } => self.state.on_placed(client_id, result, now),
                        Internal::Removed { client_ids, ops, result } => {
                            // 过时的回执（请求超时后又发过新请求）：这些单不用它更新
                            let current = self.state.current_ids(&client_ids, &ops);
                            if current.len() < client_ids.len() {
                                debug!(stale = client_ids.len() - current.len(), "丢弃过时的撤单回执");
                            }
                            self.state.on_removed(&current, result, now)
                        }
                        Internal::OpenOrders(Ok(list)) => {
                            open_orders_health.ok(now, &ev_tx);
                            self.state.on_open_orders(&list, now)
                        }
                        Internal::OpenOrders(Err(e)) => {
                            open_orders_health.failed(now, &e, &ev_tx);
                            (vec![], vec![])
                        }
                        Internal::OrderStatus { client_id, op, result } => {
                            if self.state.is_current(client_id, op) {
                                self.state.on_order_status(client_id, result, now)
                            } else {
                                debug!(client_id, "丢弃过时的查单回执");
                                (vec![], vec![])
                            }
                        }
                        Internal::Balances { market, block, a, b } => {
                            if let Some(reason) = self.state.on_balances(&market, block, a, b) {
                                error!(market = %market, "{reason}");
                                // 链上余额和成交记录对不上：真实敞口未知
                                let _ = ev_tx.send(Event::Halt { market: Some(market), reason, unknown_exposure: true });
                            }
                            (vec![], vec![])
                        }
                    }
                }
            };
            for r in reports {
                send(r);
            }
            for a in actions {
                self.spawn_io(a, &itx, &cancel_permits, &read_permits);
            }
        }
    }
}

/// 运行中的撤单：每次尝试占一个撤单名额，被限流（429）时先**释放名额**再等窗口重置，
/// 免得几个被限流的请求占满名额、把别的撤单也堵住。最多重试 2 次。
/// 启动时读 Predict 持仓最多试几次（持仓数量和链上对不上时等 5 秒再读）。
const POSITION_READ_ATTEMPTS: u32 = 3;

/// 链上持有 `amount`（wei）的这个 token 的成本：Predict 记的持仓数量要和链上一致（索引没落后），
/// 才用它的平均买入价。对不上、没有平均价时返回 None。
pub fn position_cost(
    pos: &HashMap<String, (u128, Option<f64>)>,
    token: &str,
    amount: u128,
) -> Option<f64> {
    if amount == 0 {
        return Some(0.0);
    }
    let (pos_amount, avg) = pos.get(token)?;
    if !near(*pos_amount, amount) {
        return None;
    }
    avg.map(|avg| avg * amount as f64 / WEI as f64)
}

/// 两组 token → 市场 合在一起。
pub fn merged_tokens(
    a: &HashMap<String, MarketId>,
    b: &HashMap<String, MarketId>,
) -> HashMap<String, MarketId> {
    a.iter()
        .chain(b)
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect()
}

/// 启动时要清掉的遗留挂单：我们管理的 token 上、当前账户的所有 OPEN 订单。
pub fn startup_leftovers(open: &[VenueOrder], tokens: &HashMap<String, MarketId>) -> Vec<String> {
    open.iter()
        .filter(|o| tokens.contains_key(&o.token_id))
        .map(|o| o.id.clone())
        .collect()
}

/// 启动清残单之后的复查：我们管理的 token 上还有挂单就拒绝启动。
/// `invalid`：刚才撤单时返回 401 的张数（只用于报错信息）。
pub async fn ensure_no_leftovers(
    rest: &PredictRest,
    tokens: &HashMap<String, MarketId>,
    invalid: usize,
) -> Result<()> {
    let open = rest
        .open_orders()
        .await
        .map_err(|e| anyhow!("复查 Predict 挂单失败：{e}"))?;
    let still = startup_leftovers(&open, tokens);
    if !still.is_empty() {
        bail!(
            "还有 {} 张遗留挂单撤不掉（撤单返回 401 的有 {invalid} 张）：{}。\
             请到 Predict 网页上手动撤掉，或运行 `prematch-mm cancel-all` 确认清空后再启动",
            still.len(),
            still.iter().take(5).cloned().collect::<Vec<_>>().join(", ")
        );
    }
    Ok(())
}

async fn remove_paced(
    rest: &PredictRest,
    permits: &Arc<Semaphore>,
    by_hash: bool,
    items: &[String],
) -> Result<RemoveResult, RestError> {
    let mut attempt = 0;
    loop {
        let result = {
            let _p = permits.clone().acquire_owned().await;
            rest.remove_once(by_hash, items).await
        };
        match result {
            Err(e) if e.status() == Some(429) && attempt < REMOVE_429_RETRIES => {
                attempt += 1;
                let wait = rest.reset_wait();
                warn!(
                    "撤单被限流，{} 毫秒后重试（等待时不占撤单名额）",
                    wait.as_millis()
                );
                tokio::time::sleep(wait).await;
            }
            other => return other,
        }
    }
}

/// 运维：撤掉当前钱包的挂单（`prematch-mm cancel-all`）。`tokens = None` 表示整个账户的所有挂单，
/// 否则只撤这些 token 上的。返回找到的挂单（撤之前的样子）和撤单结果。
pub async fn cancel_all_open(
    rest: &PredictRest,
    tokens: Option<&HashSet<String>>,
) -> Result<(Vec<VenueOrder>, RemoveResult)> {
    let open = rest
        .open_orders()
        .await
        .map_err(|e| anyhow!("读取挂单失败：{e}"))?;
    let found: Vec<VenueOrder> = open
        .into_iter()
        .filter(|o| tokens.is_none_or(|t| t.contains(&o.token_id)))
        .collect();
    let ids: Vec<String> = found.iter().map(|o| o.id.clone()).collect();
    let r = rest
        .remove_orders_split(&ids, None)
        .await
        .map_err(|e| anyhow!("撤单失败：{e}"))?;
    Ok((found, r))
}

#[cfg(test)]
mod tests {
    use super::*;

    const TEST_KEY: &str = "0x4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318";

    fn opts() -> BodyOptions {
        BodyOptions {
            post_only: true,
            self_trade_prevention: Some("CANCEL_TAKER".into()),
        }
    }

    #[test]
    fn significant_digits_like_sdk() {
        assert_eq!(
            retain_significant_digits(456_700_000_000_000_000, 3),
            456_000_000_000_000_000
        );
        assert_eq!(
            retain_significant_digits(470_000_000_000_000_000, 3),
            470_000_000_000_000_000
        );
        assert_eq!(
            retain_significant_digits(123_456_000_000_000_000_000, 5),
            123_450_000_000_000_000_000
        );
        assert_eq!(retain_significant_digits(999, 5), 999);
        assert_eq!(retain_significant_digits(0, 3), 0);
    }

    #[test]
    fn limit_amounts_like_sdk() {
        let price = price_to_wei(0.47, 0.01).unwrap();
        assert_eq!(price, 470_000_000_000_000_000);
        let qty = shares_to_wei(50.0);
        assert_eq!(qty, 50 * WEI);
        let buy = limit_amounts(true, price, qty).unwrap();
        assert_eq!(buy.maker_amount, 23_500_000_000_000_000_000);
        assert_eq!(buy.taker_amount, 50 * WEI);
        let sell = limit_amounts(false, price, qty).unwrap();
        assert_eq!(sell.maker_amount, 50 * WEI);
        assert_eq!(sell.taker_amount, 23_500_000_000_000_000_000);
        assert!(limit_amounts(true, price, MIN_QTY_WEI - 1).is_err());
        assert_eq!(price_to_wei(0.535, 0.001).unwrap(), 535_000_000_000_000_000);
        assert_eq!(shares_to_wei(12.345), 1234 * (WEI / 100));
        // 1234.56 股超过 5 位有效数字：SDK 会截断成 1234.5
        let big = limit_amounts(true, price, shares_to_wei(1234.56)).unwrap();
        assert_eq!(big.quantity, 12345 * (WEI / 10));
        // 0.47 × 1234.5 = 580.215 USDT（大整数精确值）；以前这里 u128 溢出，700 股以上的单根本下不了
        assert_eq!(big.maker_amount, 580_215_000_000_000_000_000);
        assert_eq!(
            mul_div_wei(999 * WEI / 1000, 99_999 * WEI),
            Some(99_899_001 * WEI / 1000)
        );
    }

    #[test]
    fn u256_decimal() {
        let v = u256_from_dec("256").unwrap();
        assert_eq!(&v[30..], &[1, 0]);
        let max = "115792089237316195423570985008687907853269984665640564039457584007913129639935";
        assert_eq!(u256_from_dec(max).unwrap(), [0xff; 32]);
        assert!(
            u256_from_dec(
                "115792089237316195423570985008687907853269984665640564039457584007913129639936"
            )
            .is_err()
        );
        assert!(u256_from_dec("12a").is_err());
    }

    #[test]
    fn wallet_address_and_recover() {
        let w = Wallet::from_hex(TEST_KEY).unwrap();
        assert_eq!(
            address_hex(&w.address),
            "0x2c7536e3605d9c16a7a3d7b1898e529396a65c23"
        );
        let digest = keccak(b"hello");
        let sig = w.sign_digest(&digest).unwrap();
        assert_eq!(recover(&digest, &sig).unwrap(), w.address);
    }

    /// 对照值由 Python eth-account（encode_typed_data + sign_message）独立计算。
    #[test]
    fn eip712_order_matches_eth_account() {
        let w = Wallet::from_hex(TEST_KEY).unwrap();
        let order = OrderData {
            salt: 123_456_789,
            maker: w.address,
            signer: w.address,
            taker: [0u8; 20],
            token_id:
                "106585164761922456203746651621390029417453862034640469075081961934906147433548"
                    .into(),
            maker_amount: 23_500_000_000_000_000_000,
            taker_amount: 50_000_000_000_000_000_000,
            expiration: 1_800_000_000,
            nonce: 0,
            fee_rate_bps: 0,
            side: 0,
            signature_type: 0,
        };
        let exchange = parse_address(contracts(56).unwrap().ctf_exchange).unwrap();
        let digest = order_digest(56, &exchange, &order).unwrap();
        assert_eq!(
            hex::encode(digest),
            "87ab20f8180ac5ccc08e93f2c26a758108c766ed1929bada4b21c43b7a6be58d"
        );
        let (body, hash) =
            signed_order_body(&w, 56, &exchange, &order, 470_000_000_000_000_000, &opts()).unwrap();
        assert_eq!(
            hash,
            "0x87ab20f8180ac5ccc08e93f2c26a758108c766ed1929bada4b21c43b7a6be58d"
        );
        assert_eq!(
            body["data"]["order"]["signature"],
            "0xd503a48a5932cef5f69155be34f9fe9d4224bb5deb7ff22b853b7767db24395f607877bc14ef4be8b66701ed835f8f82c1eb3a84be497a8adfe980b7c87de07a1c"
        );
        assert_eq!(body["data"]["pricePerShare"], "470000000000000000");
        assert_eq!(body["data"]["strategy"], "LIMIT");
        assert_eq!(body["data"]["order"]["side"], 0);
        assert_eq!(
            body["data"]["order"]["expiration"], "1800000000",
            "uint256 字段用十进制字符串"
        );
        // EIP-191 登录签名
        assert_eq!(
            hex::encode(w.personal_sign("predict login").unwrap()),
            "abdc10184569ec919c21c86ccabe2542d931203122f1a202b79f27a9e88419cc6a3fbb6cba41b7d93c5a626b6f1294e5f63e21f59c5b73d2fee9014bde6d24fd1b"
        );
    }

    #[test]
    fn body_has_post_only_and_stp_and_redacts() {
        let w = Wallet::from_hex(TEST_KEY).unwrap();
        let order = OrderData {
            salt: 1,
            maker: w.address,
            signer: w.address,
            taker: [0u8; 20],
            token_id: "1".into(),
            maker_amount: 1,
            taker_amount: 2,
            expiration: 4_102_444_800,
            nonce: 0,
            fee_rate_bps: 200,
            side: 0,
            signature_type: 0,
        };
        let exchange = parse_address(contracts(56).unwrap().ctf_exchange).unwrap();
        let (body, _) = signed_order_body(&w, 56, &exchange, &order, 1, &opts()).unwrap();
        assert_eq!(body["data"]["isPostOnly"], true);
        assert_eq!(body["data"]["selfTradePrevention"], "CANCEL_TAKER");
        let shown = redact_body(&body).to_string();
        let sig = body["data"]["order"]["signature"].as_str().unwrap();
        assert!(!shown.contains(&sig[10..]), "日志里不能出现完整签名");
        assert!(shown.contains("已打码"));
        let (plain, _) = signed_order_body(
            &w,
            56,
            &exchange,
            &order,
            1,
            &BodyOptions {
                post_only: false,
                self_trade_prevention: None,
            },
        )
        .unwrap();
        assert!(plain["data"].get("isPostOnly").is_none());
    }

    #[test]
    fn salts_are_random_and_below_2_63() {
        let a = new_salt();
        let b = new_salt();
        assert_ne!(a, b);
        assert!(a < (1u64 << 63) && b < (1u64 << 63));
    }

    #[test]
    fn strict_rpc_parsing() {
        let owner = parse_address("0x2c7536E3605D9C16a7a3D7b1898e529396a65c23").unwrap();
        let data = balance_of_calldata(&owner, "1").unwrap();
        assert!(data.starts_with("0x00fdd58e"));
        assert_eq!(data.len(), 2 + 8 + 128);
        assert!(erc20_balance_calldata(&owner).starts_with("0x70a08231"));
        let ok: Value = serde_json::from_str(r#"{"jsonrpc":"2.0","id":1,"result":"0x0000000000000000000000000000000000000000000000000de0b6b3a7640000"}"#).unwrap();
        assert_eq!(parse_uint_result(&ok).unwrap(), WEI);
        // 以前缺失/null 会被当成 0，伪造出一笔卖出成交
        for bad in [
            r#"{"jsonrpc":"2.0","id":1,"result":null}"#,
            r#"{"jsonrpc":"2.0","id":1}"#,
            r#"{"result":"0x"}"#,
            r#"{"error":{"code":-32000}}"#,
        ] {
            assert!(
                parse_uint_result(&serde_json::from_str(bad).unwrap()).is_err(),
                "{bad}"
            );
        }
        assert_eq!(
            parse_block_number(&serde_json::from_str(r#"{"result":"0x10"}"#).unwrap()).unwrap(),
            16
        );
    }

    #[test]
    fn response_parsing() {
        let now = Utc::now();
        let v: Value = serde_json::from_str(r#"{"success":true,"data":{"marketId":1,"updateTimestampMs":1700000000123,"bids":[[0.45,100],[0.44,20]],"asks":[[0.55,10]]}}"#).unwrap();
        let b = parse_orderbook(&v, now).unwrap();
        assert_eq!(b.best_bid().unwrap().price, 0.45);
        assert_eq!(b.best_ask().unwrap().size, 10.0);
        assert_eq!(b.updated_at.unwrap().timestamp_millis(), 1_700_000_000_123);
        // 审计 P2-1：缺 bids/asks 的 200 不能当成新鲜的空盘口
        let broken: Value =
            serde_json::from_str(r#"{"success":true,"data":{"marketId":1}}"#).unwrap();
        assert!(parse_orderbook(&broken, now).is_err());
        let empty: Value =
            serde_json::from_str(r#"{"success":true,"data":{"bids":[],"asks":[]}}"#).unwrap();
        assert!(parse_orderbook(&empty, now).unwrap().best_bid().is_none());
        // 审计 P2-7：未来时间戳截到现在
        let future = (now + Duration::hours(3)).timestamp_millis();
        let f: Value = serde_json::from_str(&format!(
            r#"{{"data":{{"updateTimestampMs":{future},"bids":[[0.45,1]],"asks":[]}}}}"#
        ))
        .unwrap();
        assert_eq!(parse_orderbook(&f, now).unwrap().updated_at, Some(now));
        // RPC 带 "error": null 是正常响应
        let ok: Value = serde_json::from_str(
            r#"{"jsonrpc":"2.0","id":1,"error":null,"result":"0x0000000000000000000000000000000000000000000000000de0b6b3a7640000"}"#,
        )
        .unwrap();
        assert_eq!(parse_uint_result(&ok).unwrap(), WEI);
        // 非标准 tick 的 wei 精确（浮点算会差几十 wei）
        assert_eq!(tick_wei(0.07).unwrap(), 70_000_000_000_000_000);
        assert_eq!(price_to_wei(0.63, 0.07).unwrap(), 630_000_000_000_000_000);
        assert_eq!(price_to_wei(0.477, 0.001).unwrap(), 477_000_000_000_000_000);
        assert_eq!(
            price_to_wei(0.009 * 37.0, 0.009).unwrap(),
            333_000_000_000_000_000
        );
        assert!(new_salt() < (1u64 << 53));
        let c: Value = serde_json::from_str(r#"{"success":true,"data":{"code":"OK","orderId":"123","orderHash":"0xAB","removalLockedUntil":null}}"#).unwrap();
        assert_eq!(
            parse_create_result(&c),
            Some(CreateResult {
                order_id: "123".into(),
                order_hash: "0xab".into()
            })
        );
        let r: Value = serde_json::from_str(
            r#"{"success":true,"removed":["1"],"noop":["2"],"rejected":["3"]}"#,
        )
        .unwrap();
        let rr = parse_remove_result(&r);
        assert_eq!(
            (rr.removed.len(), rr.noop.len(), rr.rejected.len()),
            (1, 1, 1)
        );
        let o: Value = serde_json::from_str(r#"{"order":{"hash":"0xAA","tokenId":"777"},"id":"9","marketId":1,"currency":"USDT","amount":"50000000000000000000","amountFilled":"10000000000000000000","status":"OPEN"}"#).unwrap();
        let vo = parse_venue_order(&o).unwrap();
        assert_eq!(
            (vo.id.as_str(), vo.hash.as_deref(), vo.amount_filled),
            ("9", Some("0xaa"), 10 * WEI)
        );
        let e = parse_error(
            400,
            r#"{"success":false,"code":400,"error":"create_order_fee_rate_too_low","message":"x"}"#,
        );
        assert_eq!(e.code(), "create_order_fee_rate_too_low");
        assert!(!e.outcome_unknown());
        assert!(parse_error(503, "oops").outcome_unknown());
        assert!(RestError::Transport("timeout".into()).outcome_unknown());
    }

    fn market_cfg() -> PredictMarket {
        let cfg: crate::config::MarketConfig = toml::from_str(
            r#"
id = "m"
sport = "cs2"
schedule = "esports"
start_time = "2030-01-01T12:00:00Z"
outcome_a = "MOUZ"
outcome_b = "THE ONE"
[predict]
market_id = "7"
token_a = "111"
token_b = "222"
"#,
        )
        .unwrap();
        PredictMarket::from_config(&cfg, 0.01).unwrap()
    }

    fn meta(a_index: u64, precision: u64) -> Value {
        serde_json::from_str(&format!(
            r#"{{"success":true,"data":{{"id":7,"tradingStatus":"OPEN","status":"REGISTERED","isNegRisk":false,"isYieldBearing":true,
              "feeRateBps":200,"makerFeeBps":0,"decimalPrecision":{precision},
              "outcomes":[{{"name":"MOUZ","indexSet":{a_index},"onChainId":"111"}},{{"name":"THE ONE","indexSet":{},"onChainId":"222"}}]}}}}"#,
            3 - a_index
        ))
        .unwrap()
    }

    #[test]
    fn market_meta_check() {
        let mut m = market_cfg();
        m.apply_meta(&meta(1, 2)).unwrap();
        assert_eq!(m.book_outcome, BookOutcome::A);
        assert_eq!(
            m.fee_rate_bps, 200,
            "按市场费率签名，否则 create_order_fee_rate_too_low"
        );
        assert!(m.yield_bearing);
        let mut m = market_cfg();
        m.apply_meta(&meta(2, 3)).unwrap();
        assert_eq!(
            m.book_outcome,
            BookOutcome::B,
            "订单簿以 indexSet=1 的结果计价"
        );
        // token 配反：名字对不上
        let mut m = market_cfg();
        std::mem::swap(&mut m.token_a, &mut m.token_b);
        assert!(m.apply_meta(&meta(1, 2)).is_err());
        // tick 比市场精度更细
        let mut m = market_cfg();
        m.tick = 0.001;
        assert!(m.apply_meta(&meta(1, 2)).is_err());
        // B 的 indexSet 缺失或和 A 重复：看不出盘口按哪个结果计价
        for bad in [serde_json::json!(1), Value::Null] {
            let mut v = meta(1, 2);
            v["data"]["outcomes"][1]["indexSet"] = bad.clone();
            let err = market_cfg().apply_meta(&v).unwrap_err().to_string();
            assert!(err.contains("indexSet"), "{bad}: {err}");
        }
        // 不合理的精度（以前 10^-400 = 0，比较里出现 NaN，检查被绕过）
        let err = market_cfg()
            .apply_meta(&meta(1, 400))
            .unwrap_err()
            .to_string();
        assert!(err.contains("decimalPrecision"), "{err}");
        // 多结果市场：风控假设 A + B = 1 不成立
        let mut three = meta(1, 2);
        three["data"]["outcomes"]
            .as_array_mut()
            .unwrap()
            .push(serde_json::json!({"name":"Draw","indexSet":4,"onChainId":"333"}));
        let err = market_cfg().apply_meta(&three).unwrap_err().to_string();
        assert!(err.contains("3 个结果"), "{err}");
        // 挂单收手续费：与报价假设不符
        let mut fee = meta(1, 2);
        fee["data"]["makerFeeBps"] = serde_json::json!(50);
        let err = market_cfg().apply_meta(&fee).unwrap_err().to_string();
        assert!(err.contains("makerFeeBps"), "{err}");
        let mut fee_str = meta(1, 2);
        fee_str["data"]["makerFeeBps"] = serde_json::json!("0");
        market_cfg().apply_meta(&fee_str).unwrap();
        let (ok, _) = tradable(&meta(1, 2), true);
        assert!(ok);
        let paused: Value =
            serde_json::from_str(r#"{"data":{"tradingStatus":"OPEN","status":"PAUSED"}}"#).unwrap();
        assert!(!tradable(&paused, true).0);
        let mne: Value = serde_json::from_str(
            r#"{"data":{"tradingStatus":"MATCHING_NOT_ENABLED","status":"REGISTERED"}}"#,
        )
        .unwrap();
        assert!(tradable(&mne, true).0 && !tradable(&mne, false).0);
    }

    fn st() -> ExecState {
        ExecState::new(&[market_cfg()], Duration::seconds(60))
    }

    fn t0() -> DateTime<Utc> {
        DateTime::from_timestamp(1_800_000_000, 0).unwrap()
    }

    /// 50 股、0.47 的买 A 单（金额 23.5 USDT）
    const Q50: OrderQty = OrderQty {
        shares: 50 * WEI,
        usdt: 23_500_000_000_000_000_000,
    };

    fn vo(id: &str, hash: &str, filled: u128, status: &str) -> VenueOrder {
        VenueOrder {
            id: id.into(),
            hash: Some(hash.into()),
            token_id: "111".into(),
            amount: 50 * WEI,
            amount_filled: filled,
            status: status.into(),
        }
    }

    fn track(s: &mut ExecState, cid: u64, hash: &str) {
        s.track(
            cid,
            "m".into(),
            Execution::BuyA,
            0.47,
            hash.into(),
            Q50,
            t0(),
        );
    }

    /// 下单并收到 201
    fn placed(s: &mut ExecState, cid: u64, hash: &str) {
        track(s, cid, hash);
        s.on_placed(
            cid,
            Ok(CreateResult {
                order_id: format!("id{cid}"),
                order_hash: hash.into(),
            }),
            t0(),
        );
    }

    fn has_cancelled(r: &[ExecReport], cid: u64) -> bool {
        r.iter()
            .any(|x| matches!(x, ExecReport::Cancelled { client_id, .. } if *client_id == cid))
    }

    #[test]
    fn place_timeout_is_unknown_not_rejected() {
        let mut s = st();
        track(&mut s, 1, "0xaa");
        let (r, _) = s.on_placed(1, Err(RestError::Transport("timeout".into())), t0());
        assert!(
            matches!(r[0], ExecReport::PlaceUnknown { .. }),
            "超时不能当成被拒，否则会重复下单"
        );
        // 按 hash 查到它其实在簿上
        let acts = s.on_tick(t0());
        assert_eq!(
            acts,
            vec![IoAction::QueryHash {
                client_id: 1,
                hash: "0xaa".into()
            }]
        );
        let (r, _) = s.on_order_status(1, Ok(Some(vo("9", "0xaa", 0, "OPEN"))), t0());
        assert!(matches!(&r[0], ExecReport::Accepted { venue_id, .. } if venue_id == "9"));
        // 另一张：多次查询都不存在 → 才视为未下单
        track(&mut s, 2, "0xbb");
        s.on_placed(2, Err(RestError::Transport("timeout".into())), t0());
        for i in 0..3 {
            let (r, _) = s.on_order_status(2, Ok(None), t0() + Duration::seconds(i));
            if i < 2 {
                assert!(r.is_empty());
            } else {
                assert!(matches!(r[0], ExecReport::Rejected { .. }));
            }
        }
    }

    /// 全撤时有查询在途的单：查询回来看到它还在簿上，要补发撤单，不能就这么留在簿上
    #[test]
    fn cancel_all_reaches_orders_with_a_query_in_flight() {
        let mut s = st();
        placed(&mut s, 1, "0xaa");
        // OPEN 列表里暂时没有它 → 按 hash 去查（在途）
        let later = t0() + Duration::seconds(10);
        s.on_open_orders(&[], later);
        let acts = s.on_tick(later);
        assert!(
            matches!(acts.as_slice(), [IoAction::QueryHash { client_id: 1, .. }]),
            "{acts:?}"
        );
        assert!(s.tracked[&1].in_flight);
        let query_op = s.op_of(1).unwrap();
        // 这时全撤：直接撤，不等那次查询（查询可能在等读接口限流）
        let acts = s.on_cancel_all(None, later);
        assert_eq!(
            acts,
            vec![IoAction::RemoveIds {
                client_ids: vec![1],
                ids: vec!["id1".into()]
            }]
        );
        // 那次查询的回执作废（执行器按请求号丢掉）；撤单在途时不再重复发撤单
        assert!(!s.is_current(1, query_op));
        assert!(s.on_cancel_all(None, later).is_empty());
        assert!(s.on_tick(later + Duration::seconds(2)).is_empty());
    }

    /// 读接口被限流、查询在等：引擎要撤的单马上撤，到时间的重撤也不等查询
    #[test]
    fn cancels_do_not_wait_behind_a_query() {
        let mut s = st();
        placed(&mut s, 1, "0xaa");
        let t = t0() + Duration::seconds(10);
        s.on_open_orders(&[], t);
        assert!(queries(&s.on_tick(t), 1));
        let (_, acts) = s.on_cancel(1, "m", t);
        assert!(removes(&acts, 1), "撤单在等查询：{acts:?}");
        // 撤单返回单个 401 → 查 → 还在簿上 → 2 秒后重撤；这时又有一次查询在途（OPEN 列表缺它）
        s.on_removed(
            &[1],
            Err(parse_error(401, r#"{"error":"unauthorized"}"#)),
            t,
        );
        s.on_order_status(1, Ok(Some(vo("id1", "0xaa", 0, "OPEN"))), t);
        let tq = t + Duration::seconds(1);
        s.tracked.get_mut(&1).unwrap().in_flight = true;
        s.tracked.get_mut(&1).unwrap().in_flight_remove = false;
        assert!(
            removes(&s.on_tick(tq + Duration::seconds(2)), 1),
            "到时间的重撤在等查询"
        );
    }

    /// 下单结果未知：超时的查询什么都没证明，要连续几次明确的 404 才当作没下成
    #[test]
    fn unknown_place_needs_consecutive_404s_not_just_query_attempts() {
        let mut s = st();
        track(&mut s, 1, "0xaa");
        s.on_placed(1, Err(RestError::Transport("timeout".into())), t0());
        for i in 0..2 {
            let (r, _) = s.on_order_status(
                1,
                Err(RestError::Transport("timeout".into())),
                t0() + Duration::seconds(i),
            );
            assert!(r.is_empty());
        }
        // 两次超时之后的第一个 404：还不能下结论（可能是主从延迟）
        let (r, _) = s.on_order_status(1, Ok(None), t0() + Duration::seconds(10));
        assert!(r.is_empty(), "一次 404 不能当成未下单：{r:?}");
        assert_eq!(s.tracked[&1].state, TState::Unknown);
        // 后来查到它其实在簿上
        let (r, _) = s.on_order_status(
            1,
            Ok(Some(vo("9", "0xaa", 0, "OPEN"))),
            t0() + Duration::seconds(13),
        );
        assert!(matches!(&r[0], ExecReport::Accepted { .. }), "{r:?}");
    }

    /// 已撤的单在观察期内单次查不到不能就此放手：撤单前撮合的部分稍后结算，仍要记成交
    #[test]
    fn final_order_survives_a_single_404_and_reports_the_late_fill() {
        let removed = |id: &str| {
            Ok(RemoveResult {
                removed: vec![id.into()],
                ..Default::default()
            })
        };
        let mut s = st();
        placed(&mut s, 1, "0xaa");
        s.on_cancel(1, "m", t0());
        let (r, _) = s.on_removed(&[1], removed("id1"), t0());
        assert!(has_cancelled(&r, 1));
        // 3 秒后的第一次查询：404
        let t = t0() + Duration::seconds(3);
        assert!(matches!(
            s.on_tick(t).as_slice(),
            [IoAction::QueryHash { client_id: 1, .. }]
        ));
        s.on_order_status(1, Ok(None), t);
        assert!(s.tracked.contains_key(&1), "单次 404 不能就此不看");
        // 再查：撤单前其实成交了 20 股
        let t = t + Duration::seconds(5);
        assert!(matches!(
            s.on_tick(t).as_slice(),
            [IoAction::QueryHash { client_id: 1, .. }]
        ));
        let (r, _) = s.on_order_status(1, Ok(Some(vo("id1", "0xaa", 20 * WEI, "CANCELLED"))), t);
        assert!(
            r.iter().any(|x| matches!(
                x,
                ExecReport::Fill { client_id: 1, shares, .. } if (*shares - 20.0).abs() < 1e-9
            )),
            "{r:?}"
        );
        // 撤单前在簿上时已经查不到过两次（读的是有延迟的副本）：撤单成功说明它还在，
        // 之后的 404 要重新数，不能再来一次就不看
        let mut s = st();
        placed(&mut s, 3, "0xcc");
        for i in 0..2 {
            s.on_order_status(3, Ok(None), t0() + Duration::seconds(10 + 5 * i));
        }
        assert!(s.tracked.contains_key(&3));
        let t = t0() + Duration::seconds(30);
        s.on_cancel(3, "m", t);
        s.on_removed(&[3], removed("id3"), t);
        s.on_order_status(3, Ok(None), t + Duration::seconds(3));
        assert!(s.tracked.contains_key(&3), "撤单后第一次 404 就不看了");
        // 连续几次都查不到才清理
        let mut s = st();
        placed(&mut s, 2, "0xbb");
        s.on_cancel(2, "m", t0());
        s.on_removed(&[2], removed("id2"), t0());
        for i in 0..NOT_FOUND_CONFIRM as i64 {
            assert!(s.tracked.contains_key(&2));
            s.on_order_status(2, Ok(None), t0() + Duration::seconds(3 + 5 * i));
        }
        assert!(s.tracked.is_empty());
    }

    fn queries(acts: &[IoAction], cid: u64) -> bool {
        acts.iter()
            .any(|a| matches!(a, IoAction::QueryHash { client_id, .. } if *client_id == cid))
    }

    fn removes(acts: &[IoAction], cid: u64) -> bool {
        acts.iter().any(|a| match a {
            IoAction::RemoveIds { client_ids, .. } | IoAction::RemoveHashes { client_ids, .. } => {
                client_ids.contains(&cid)
            }
            _ => false,
        })
    }

    /// 延迟副本回了一个旧的 OPEN：已撮合、等结算的单要接着查、到时间要报警，不能就此卡住
    #[test]
    fn stale_open_from_a_lagging_replica_does_not_freeze_a_settling_order() {
        let mut s = st();
        placed(&mut s, 1, "0xaa");
        let mut t = t0() + Duration::seconds(5);
        let (r, _) = s.on_order_status(1, Ok(Some(vo("id1", "0xaa", 20 * WEI, "FILLED"))), t);
        assert!(
            r.iter().any(|x| matches!(x, ExecReport::Settling { .. })),
            "{r:?}"
        );
        let mut asked = 0;
        let mut faults = 0;
        for _ in 0..60 {
            t += Duration::seconds(2);
            let acts = s.on_tick(t);
            if queries(&acts, 1) {
                asked += 1;
                // 每次都是旧副本：还在簿上
                let (r, _) = s.on_order_status(1, Ok(Some(vo("id1", "0xaa", 20 * WEI, "OPEN"))), t);
                faults += r
                    .iter()
                    .filter(|x| matches!(x, ExecReport::Fault { .. }))
                    .count();
            }
        }
        assert!(asked >= 20, "结算中的单只查了 {asked} 次");
        assert_eq!(faults, 1, "超过观察期仍未结算要报警（只报一次）");
        assert_eq!(s.tracked[&1].state, TState::Settling);
    }

    /// 撤单后观察期内读到旧的 OPEN：接着查，撤单前已撮合的成交不能漏记
    #[test]
    fn stale_open_after_a_cancel_keeps_watching_for_the_late_fill() {
        let mut s = st();
        placed(&mut s, 1, "0xaa");
        s.on_cancel(1, "m", t0());
        let removed = Ok(RemoveResult {
            removed: vec!["id1".into()],
            ..Default::default()
        });
        s.on_removed(&[1], removed, t0());
        let t = t0() + Duration::seconds(3);
        assert!(queries(&s.on_tick(t), 1));
        s.on_order_status(1, Ok(Some(vo("id1", "0xaa", 0, "OPEN"))), t);
        // 5 秒后再查：其实撤单前成交了 20 股
        let t = t + Duration::seconds(5);
        assert!(queries(&s.on_tick(t), 1), "读到旧的 OPEN 后就不再查了");
        let (r, _) = s.on_order_status(1, Ok(Some(vo("id1", "0xaa", 20 * WEI, "CANCELLED"))), t);
        assert!(
            r.iter().any(
                |x| matches!(x, ExecReport::Fill { shares, .. } if (*shares - 20.0).abs() < 1e-9)
            ),
            "{r:?}"
        );
    }

    /// 没见过的状态（例如 MATCHING）：结果未知的单要接着查
    #[test]
    fn unrecognised_status_keeps_an_unknown_order_under_query() {
        let mut s = st();
        track(&mut s, 1, "0xaa");
        s.on_placed(1, Err(RestError::Transport("timeout".into())), t0());
        let t = t0() + Duration::seconds(3);
        assert!(queries(&s.on_tick(t), 1));
        s.on_order_status(1, Ok(Some(vo("id1", "0xaa", 0, "MATCHING"))), t);
        assert!(queries(&s.on_tick(t + Duration::seconds(3)), 1));
    }

    /// 撤单后查到仍在簿上：2 秒后重撤。OPEN 列表每 2 秒来一次，不能每次都把重撤往后推
    #[test]
    fn open_lists_every_two_seconds_do_not_starve_the_cancel_retry() {
        let mut s = st();
        placed(&mut s, 1, "0xaa");
        let t = t0() + Duration::seconds(10);
        s.on_open_orders(&[], t);
        assert!(queries(&s.on_tick(t), 1));
        // 撤单直接发出（取代在途的查询）；单个 401 → 查 → 还在簿上 → 稍后重撤
        assert!(removes(&s.on_cancel_all(None, t), 1));
        let (_, acts) = s.on_removed(
            &[1],
            Err(parse_error(401, r#"{"error":"unauthorized"}"#)),
            t,
        );
        assert!(queries(&acts, 1));
        s.on_order_status(
            1,
            Ok(Some(vo("id1", "0xaa", 0, "OPEN"))),
            t + Duration::seconds(1),
        );
        let mut retried = None;
        for i in 2..=12 {
            let now = t + Duration::seconds(i);
            if i % 2 == 0 {
                s.on_open_orders(&[vo("id1", "0xaa", 0, "OPEN")], now);
            }
            if removes(&s.on_tick(now), 1) {
                retried = Some(i);
                break;
            }
        }
        assert!(
            retried.is_some_and(|i| i <= 3),
            "重撤一直轮不到：{retried:?}"
        );
    }

    /// amount 对不上（报了 Fault）也要接着处理订单状态：结果未知的单查到在簿上，要能撤掉
    #[test]
    fn amount_mismatch_does_not_stop_an_unknown_order_from_being_cancelled() {
        let mut s = st();
        track(&mut s, 1, "0xaa");
        s.on_placed(1, Err(RestError::Transport("timeout".into())), t0());
        s.on_cancel(1, "m", t0());
        let t = t0() + Duration::seconds(3);
        assert!(queries(&s.on_tick(t), 1));
        let mut odd = vo("id1", "0xaa", 0, "OPEN");
        odd.amount = 7 * WEI;
        let (r, acts) = s.on_order_status(1, Ok(Some(odd)), t);
        assert!(
            r.iter().any(|x| matches!(x, ExecReport::Fault { .. })),
            "{r:?}"
        );
        assert!(
            removes(&acts, 1),
            "单位对不上的单停在“未知”，永远撤不掉：{acts:?}"
        );
    }

    /// 交易所没给 amount（解析成 0）：先不定成交量单位；有成交却定不了单位就报警、不记账
    #[test]
    fn missing_amount_does_not_lock_the_fill_unit() {
        let mut s = st();
        placed(&mut s, 1, "0xaa");
        let mut bare = vo("id1", "0xaa", 0, "OPEN");
        bare.amount = 0;
        s.on_open_orders(std::slice::from_ref(&bare), t0() + Duration::seconds(2));
        assert!(s.tracked[&1].unit.is_none());
        // 之后给了 amount，按 USDT 计：成交量也按 USDT 换算（9.4 USDT @0.47 = 20 股）
        let mut usdt = vo("id1", "0xaa", 9_400_000_000_000_000_000, "OPEN");
        usdt.amount = Q50.usdt;
        let (r, _) = s.on_open_orders(&[usdt], t0() + Duration::seconds(4));
        assert!(
            r.iter().any(
                |x| matches!(x, ExecReport::Fill { shares, .. } if (*shares - 20.0).abs() < 1e-9)
            ),
            "{r:?}"
        );
        // 有成交、但始终没给 amount：报 Fault，不按股数瞎记
        let mut s = st();
        placed(&mut s, 2, "0xbb");
        let mut filled = vo("id2", "0xbb", 20 * WEI, "OPEN");
        filled.amount = 0;
        let (r, _) = s.on_open_orders(&[filled], t0() + Duration::seconds(2));
        assert!(
            r.iter().any(|x| matches!(x, ExecReport::Fault { .. })),
            "{r:?}"
        );
        assert!(
            !r.iter().any(|x| matches!(x, ExecReport::Fill { .. })),
            "{r:?}"
        );
    }

    #[test]
    fn http_408_is_outcome_unknown() {
        assert!(parse_error(408, "{}").outcome_unknown());
        assert!(!parse_error(400, "{}").outcome_unknown());
    }

    #[test]
    fn definite_rejection_frees_slot() {
        let mut s = st();
        track(&mut s, 1, "0xaa");
        let (r, _) = s.on_placed(
            1,
            Err(parse_error(
                400,
                r#"{"error":"create_order_expiry_too_soon","message":"x"}"#,
            )),
            t0(),
        );
        assert!(
            matches!(&r[0], ExecReport::Rejected { reason, .. } if reason.starts_with("create_order_expiry_too_soon"))
        );
        assert!(s.tracked.is_empty());
    }

    #[test]
    fn remove_response_lists_are_respected() {
        let mut s = st();
        for (cid, h) in [(1, "0xaa"), (2, "0xbb"), (3, "0xcc")] {
            placed(&mut s, cid, h);
        }
        let acts = s.on_cancel_all(None, t0());
        assert_eq!(acts.len(), 1);
        let rr = RemoveResult {
            removed: vec!["id1".into()],
            noop: vec!["id2".into()],
            rejected: vec!["id3".into()],
            ..Default::default()
        };
        let (r, acts) = s.on_removed(&[1, 2, 3], Ok(rr), t0());
        assert!(has_cancelled(&r, 1));
        // noop（已成交或已撤）：先查清楚，不能马上告诉引擎“已撤”
        assert!(!has_cancelled(&r, 2));
        assert_eq!(
            acts,
            vec![IoAction::QueryHash {
                client_id: 2,
                hash: "0xbb".into()
            }]
        );
        // HTTP 200 里的 rejected：仍在簿上，不能当成已撤
        assert!(r.iter().any(|x| matches!(
            x,
            ExecReport::CancelRejected {
                client_id: 3,
                gone: false,
                ..
            }
        )));
        assert_eq!(s.tracked[&3].state, TState::Open);
    }

    /// P0-3：撤单 noop（撤单途中已经成交）在查清之前不能关单
    #[test]
    fn cancel_noop_is_resolved_by_query_before_closing() {
        let mut s = st();
        placed(&mut s, 1, "0xaa");
        let (_, a) = s.on_cancel(1, "m", t0());
        assert_eq!(a.len(), 1);
        let (r, acts) = s.on_removed(
            &[1],
            Ok(RemoveResult {
                noop: vec!["id1".into()],
                ..Default::default()
            }),
            t0(),
        );
        assert!(r.is_empty(), "查清前不发 Cancelled：{r:?}");
        assert!(matches!(acts[0], IoAction::QueryHash { client_id: 1, .. }));
        // 查到：已撮合但还没结算 → 告诉引擎“结算中”，继续占额度
        let (r, _) = s.on_order_status(1, Ok(Some(vo("id1", "0xaa", 0, "FILLED"))), t0());
        assert_eq!(
            r,
            vec![ExecReport::Settling {
                market: "m".into(),
                client_id: 1
            }]
        );
        // 结算到账：记成交、关单
        let t1 = t0() + Duration::seconds(5);
        let (r, _) = s.on_order_status(1, Ok(Some(vo("id1", "0xaa", 50 * WEI, "FILLED"))), t1);
        assert!(matches!(&r[0], ExecReport::Fill { shares, .. } if (*shares - 50.0).abs() < 1e-9));
        assert!(has_cancelled(&r, 1));
        // 另一张 noop 查到其实是已撤（CANCELLED）→ 这时才关单
        placed(&mut s, 2, "0xbb");
        s.on_cancel(2, "m", t0());
        s.on_removed(
            &[2],
            Ok(RemoveResult {
                noop: vec!["id2".into()],
                ..Default::default()
            }),
            t0(),
        );
        let (r, _) = s.on_order_status(2, Ok(Some(vo("id2", "0xbb", 0, "CANCELLED"))), t0());
        assert!(has_cancelled(&r, 2));
    }

    /// P0-2：交易所已撮合（FILLED）但 amountFilled 还没到：不能当成已撤，部分结算逐笔记成交
    #[test]
    fn filled_but_unsettled_keeps_the_order_and_faults_on_timeout() {
        let mut s = st();
        placed(&mut s, 1, "0xaa");
        // 不在 OPEN 列表里了 → 查 → FILLED 0
        let t = t0() + Duration::seconds(4);
        s.on_open_orders(&[], t);
        assert!(matches!(s.on_tick(t)[0], IoAction::QueryHash { .. }));
        let (r, _) = s.on_order_status(1, Ok(Some(vo("id1", "0xaa", 0, "FILLED"))), t);
        assert!(matches!(r[..], [ExecReport::Settling { .. }]));
        assert_eq!(s.tracked[&1].state, TState::Settling);
        // 引擎此时想撤：撤不掉，提醒它在结算
        let (r, a) = s.on_cancel(1, "m", t);
        assert!(a.is_empty() && matches!(r[0], ExecReport::Settling { .. }));
        // 结算一部分：记 20 股，仍不关单
        let t2 = t + Duration::seconds(2);
        assert!(matches!(s.on_tick(t2)[0], IoAction::QueryHash { .. }));
        let (r, _) = s.on_order_status(1, Ok(Some(vo("id1", "0xaa", 20 * WEI, "FILLED"))), t2);
        assert!(
            matches!(&r[..], [ExecReport::Fill { shares, .. }] if (*shares - 20.0).abs() < 1e-9)
        );
        // 超过观察期还没结算完 → 熔断（不关单）
        let late = t + Duration::seconds(61);
        let (r, _) = s.on_order_status(1, Ok(Some(vo("id1", "0xaa", 20 * WEI, "FILLED"))), late);
        assert!(r.iter().any(|x| matches!(x, ExecReport::Fault { .. })));
        assert!(!has_cancelled(&r, 1));
        assert_eq!(s.tracked[&1].state, TState::Settling);
    }

    /// 限流重置时间：相对秒数照用；Unix 时间戳换算；离谱的值不超过 2 分钟
    #[test]
    fn rate_limit_reset_values_are_sane() {
        let now = Utc::now();
        assert_eq!(reset_at_from(30, now), now + Duration::seconds(30));
        let epoch = now.timestamp() + 45;
        assert_eq!(reset_at_from(epoch, now), now + Duration::seconds(45));
        assert_eq!(
            reset_at_from(4_000_000_000, now),
            now + Duration::seconds(MAX_RATE_RESET_SECS)
        );
        assert_eq!(
            reset_at_from(100_000, now),
            now + Duration::seconds(MAX_RATE_RESET_SECS)
        );
        assert_eq!(reset_at_from(-5, now), now);
    }

    /// 授权额度：调用数据按 allowance(address,address) 编码；“无限授权”（2^256 − 1）不报错
    #[test]
    fn allowance_calls_and_unlimited_values() {
        let owner = parse_address("0x1111111111111111111111111111111111111111").unwrap();
        let spender = parse_address("0x8BC070BEdAB741406F4B1Eb65A72bee27894B689").unwrap();
        let data = erc20_allowance_calldata(&owner, &spender);
        assert!(data.starts_with("0xdd62ed3e"), "{data}");
        assert_eq!(data.len(), 2 + 8 + 64 * 2);
        assert!(data.ends_with("8bc070bedab741406f4b1eb65a72bee27894b689"));
        let max = json!({"result": format!("0x{}", "f".repeat(64))});
        assert_eq!(parse_uint_result_saturating(&max).unwrap(), u128::MAX);
        let zero = json!({"result": format!("0x{}", "0".repeat(64))});
        assert_eq!(parse_uint_result_saturating(&zero).unwrap(), 0);
        assert!(parse_uint_result_saturating(&json!({"result": null})).is_err());
    }

    /// 余额核对连到落后的节点（区块号倒退）：这一轮不用，不能拿旧余额覆盖
    #[test]
    fn balance_reads_from_a_lagging_node_are_skipped() {
        let mut last = None;
        assert!(block_advanced(&mut last, 100));
        assert!(block_advanced(&mut last, 100), "同一区块可以");
        assert!(!block_advanced(&mut last, 99), "倒退的区块不用");
        assert_eq!(last, Some(100));
        assert!(block_advanced(&mut last, 101));
    }

    /// 结果未知的单在查询途中被 OPEN 列表（或迟到的下单回执）证实在簿上，而引擎早就要撤：
    /// 查询回来后要接着撤，不能停在 Open 把撤单吞掉
    #[test]
    fn a_cancel_requested_while_a_query_is_in_flight_is_not_lost() {
        for via_placed_reply in [false, true] {
            let mut s = st();
            track(&mut s, 1, "0xaa");
            s.on_placed(1, Err(RestError::Transport("timeout".into())), t0());
            assert!(matches!(
                s.on_tick(t0()).as_slice(),
                [IoAction::QueryHash { client_id: 1, .. }]
            ));
            assert!(s.tracked[&1].in_flight);
            s.on_cancel(1, "m", t0());
            let t = t0() + Duration::seconds(1);
            if via_placed_reply {
                s.on_placed(
                    1,
                    Ok(CreateResult {
                        order_id: "id1".into(),
                        order_hash: "0xaa".into(),
                    }),
                    t,
                );
            } else {
                s.on_open_orders(&[vo("id1", "0xaa", 0, "OPEN")], t);
            }
            // 在途的查询回来：还在簿上
            let t = t + Duration::seconds(1);
            s.on_order_status(1, Ok(Some(vo("id1", "0xaa", 0, "OPEN"))), t);
            let mut removed = false;
            for i in 1..=5 {
                let acts = s.on_tick(t + Duration::seconds(i));
                if acts
                    .iter()
                    .any(|a| matches!(a, IoAction::RemoveIds { client_ids, .. } | IoAction::RemoveHashes { client_ids, .. } if client_ids == &vec![1]))
                {
                    removed = true;
                    break;
                }
            }
            assert!(removed, "via_placed_reply={via_placed_reply}: 撤单被吞掉了");
        }
    }

    /// 私钥读错时的报错里不能有私钥本身（不是 UTF-8、不是十六进制）
    #[test]
    fn key_errors_never_contain_the_key() {
        use std::os::unix::ffi::OsStringExt;
        let secret = &TEST_KEY[2..];
        let mut raw = vec![0xffu8];
        raw.extend_from_slice(secret.as_bytes());
        let r = Err(std::env::VarError::NotUnicode(
            std::ffi::OsString::from_vec(raw),
        ));
        let e = format!("{:#}", env_secret("K", r).unwrap_err());
        assert!(!e.contains(&secret[..16]), "{e}");
        let bad = format!("{}zz", &secret[..62]);
        let Err(e) = Wallet::from_hex(&bad) else {
            panic!("非法私钥被接受了")
        };
        let e = format!("{e:#}");
        assert!(!e.contains("position") && !e.contains('z'), "{e}");
    }

    /// 撤单回执证明交易所认得这张单（removal lock 拒撤、noop）：之前查不到的次数作废，
    /// 再来一次假 404 不能把它当成已撤（活单还在簿上时引擎会在同侧补单）
    #[test]
    fn a_cancel_reply_that_knows_the_order_resets_the_404_count() {
        for (name, rr) in [
            (
                "rejected",
                RemoveResult {
                    rejected: vec!["id1".into()],
                    ..Default::default()
                },
            ),
            (
                "noop",
                RemoveResult {
                    noop: vec!["id1".into()],
                    ..Default::default()
                },
            ),
        ] {
            let mut s = st();
            placed(&mut s, 1, "0xaa");
            for i in 0..2 {
                s.on_order_status(1, Ok(None), t0() + Duration::seconds(i));
            }
            let t = t0() + Duration::seconds(10);
            s.on_cancel(1, "m", t);
            s.on_removed(&[1], Ok(rr), t);
            let (r, _) = s.on_order_status(1, Ok(None), t + Duration::seconds(2));
            assert!(!has_cancelled(&r, 1), "{name}: 一次 404 就当成已撤：{r:?}");
            assert!(s.tracked[&1].state != TState::Final, "{name}");
        }
    }

    /// P0-4：200 但内容不对是错误；应在簿上的单要连续 3 次 404 才当作已不存在
    #[test]
    fn malformed_200_is_an_error_and_404_needs_confirmation() {
        assert!(parse_order_response(&json!({"data": {}})).is_err());
        assert!(parse_order_response(&json!({"success": false})).is_err());
        let mut s = st();
        placed(&mut s, 1, "0xaa");
        for i in 0..2 {
            let (r, _) = s.on_order_status(1, Ok(None), t0() + Duration::seconds(i));
            assert!(r.is_empty(), "第 {} 次 404 不能关单", i + 1);
        }
        let (r, _) = s.on_order_status(1, Ok(None), t0() + Duration::seconds(3));
        assert!(has_cancelled(&r, 1));
        // 网关异常（解析失败）不算 404：不关单，退避再查
        placed(&mut s, 2, "0xbb");
        for i in 0..5 {
            let (r, _) = s.on_order_status(
                2,
                Err(RestError::Parse("bad".into())),
                t0() + Duration::seconds(i),
            );
            assert!(r.is_empty());
        }
        assert_eq!(s.tracked[&2].state, TState::Open);
    }

    #[test]
    fn batch_401_is_split_but_not_on_reauth_failure() {
        let mut s = st();
        for (cid, h) in [(1, "0xaa"), (2, "0xbb")] {
            placed(&mut s, cid, h);
        }
        s.on_cancel_all(None, t0());
        let (_, acts) = s.on_removed(
            &[1, 2],
            Err(parse_error(401, r#"{"error":"unauthorized"}"#)),
            t0(),
        );
        assert_eq!(acts.len(), 2, "一个坏 id 会让整批 401：拆成单个重试");
        // 重新登录本身失败：不拆批（否则 100 张单变成 100 次撤单 + 100 次登录）
        let mut s = st();
        for (cid, h) in [(1, "0xaa"), (2, "0xbb")] {
            placed(&mut s, cid, h);
        }
        s.on_cancel_all(None, t0());
        let (r, acts) = s.on_removed(
            &[1, 2],
            Err(RestError::Status {
                status: 401,
                code: "reauth_failed".into(),
                message: "x".into(),
            }),
            t0(),
        );
        assert!(acts.is_empty());
        assert_eq!(r.len(), 2);
    }

    /// 整批 401 对半拆，不是一次拆成单个：一个坏 id 在 8 张单里，只要几轮就定位到
    #[test]
    fn batch_401_is_bisected() {
        let mut s = st();
        let hashes: Vec<String> = (1..=8).map(|i| format!("0x{i:02x}")).collect();
        for (i, h) in hashes.iter().enumerate() {
            placed(&mut s, i as u64 + 1, h);
        }
        s.on_cancel_all(None, t0());
        let all: Vec<u64> = (1..=8).collect();
        let (_, acts) = s.on_removed(
            &all,
            Err(parse_error(401, r#"{"error":"unauthorized"}"#)),
            t0(),
        );
        let sizes: Vec<usize> = acts
            .iter()
            .map(|a| match a {
                IoAction::RemoveIds { client_ids, .. }
                | IoAction::RemoveHashes { client_ids, .. } => client_ids.len(),
                other => panic!("{other:?}"),
            })
            .collect();
        assert_eq!(sizes, vec![4, 4], "{acts:?}");
    }

    /// P1-6：单笔撤单 401 → 查 → 仍在簿上 → 重撤；查单的重试永远是查单
    #[test]
    fn single_401_then_still_open_retries_the_cancel() {
        let mut s = st();
        placed(&mut s, 1, "0xaa");
        s.on_cancel(1, "m", t0());
        let (_, acts) = s.on_removed(
            &[1],
            Err(parse_error(401, r#"{"error":"unauthorized"}"#)),
            t0(),
        );
        assert!(matches!(
            acts[..],
            [IoAction::QueryHash { client_id: 1, .. }]
        ));
        // 查询失败一次：重试仍然是查询（不会被当成撤单发出去）
        let (_, _) = s.on_order_status(1, Err(RestError::Transport("t".into())), t0());
        let acts = s.on_tick(t0() + Duration::seconds(6));
        assert!(matches!(acts[..], [IoAction::QueryHash { .. }]), "{acts:?}");
        // 查到还在簿上 → 2 秒后重撤
        let t1 = t0() + Duration::seconds(6);
        let (r, a) = s.on_order_status(1, Ok(Some(vo("id1", "0xaa", 0, "OPEN"))), t1);
        assert!(r.is_empty() && a.is_empty());
        let acts = s.on_tick(t1 + Duration::seconds(2));
        assert!(matches!(acts[..], [IoAction::RemoveIds { .. }]), "{acts:?}");
    }

    /// P1-7：终结后的观察期结束，查单出错也不再无限续查
    #[test]
    fn final_orders_stop_polling_after_the_watch_window() {
        let mut s = st();
        placed(&mut s, 1, "0xaa");
        s.on_cancel(1, "m", t0());
        s.on_removed(
            &[1],
            Ok(RemoveResult {
                removed: vec!["id1".into()],
                ..Default::default()
            }),
            t0(),
        );
        let mut t = t0();
        for _ in 0..30 {
            t += Duration::seconds(5);
            for a in s.on_tick(t) {
                if let IoAction::QueryHash { client_id, .. } = a {
                    s.on_order_status(client_id, Err(RestError::Transport("x".into())), t);
                }
            }
        }
        assert!(s.tracked.is_empty(), "观察期过后应清理：{:?}", s.tracked);
    }

    /// P1-10：amount 以 USDT 计时按金额换算成股；两种单位都对不上就熔断、不记账
    #[test]
    fn amount_unit_is_detected_per_order() {
        let mut s = st();
        placed(&mut s, 1, "0xaa");
        let usdt = |x: f64| (x * WEI as f64) as u128;
        let v = VenueOrder {
            amount: usdt(23.5),
            amount_filled: usdt(4.7),
            ..vo("id1", "0xaa", 0, "OPEN")
        };
        let (r, _) = s.on_open_orders(&[v], t0());
        assert!(
            matches!(&r[..], [ExecReport::Fill { shares, .. }] if (*shares - 10.0).abs() < 1e-6),
            "{r:?}"
        );
        placed(&mut s, 2, "0xbb");
        let weird = VenueOrder {
            amount: 7 * WEI,
            amount_filled: WEI,
            ..vo("id2", "0xbb", 0, "OPEN")
        };
        let (r, _) = s.on_open_orders(&[weird], t0());
        assert!(matches!(&r[..], [ExecReport::Fault { .. }]), "{r:?}");
    }

    #[test]
    fn fills_come_from_amount_filled_per_order() {
        let mut s = st();
        placed(&mut s, 1, "0xaa");
        let (r, _) = s.on_open_orders(&[vo("id1", "0xaa", 10 * WEI, "OPEN")], t0());
        assert!(
            matches!(&r[0], ExecReport::Fill { shares, fill_id, .. } if (*shares - 10.0).abs() < 1e-9 && fill_id == "0xaa:10000000000000000000")
        );
        // 同一快照再来一次：不重复
        let (r, _) = s.on_open_orders(&[vo("id1", "0xaa", 10 * WEI, "OPEN")], t0());
        assert!(r.is_empty());
        // 先撤（removed），撤单前已撮合的 5 股稍后结算：观察期内按 hash 查到，仍计入原订单
        s.on_cancel(1, "m", t0());
        s.on_removed(
            &[1],
            Ok(RemoveResult {
                removed: vec!["id1".into()],
                ..Default::default()
            }),
            t0(),
        );
        let (r, _) = s.on_order_status(
            1,
            Ok(Some(vo("id1", "0xaa", 15 * WEI, "CANCELLED"))),
            t0() + Duration::seconds(4),
        );
        assert!(
            matches!(&r[0], ExecReport::Fill { client_id: 1, shares, .. } if (*shares - 5.0).abs() < 1e-9)
        );
    }

    #[test]
    fn early_venue_cancel_is_reported_as_rejection() {
        let mut s = st();
        placed(&mut s, 1, "0xaa");
        // 4 秒后 OPEN 列表里没有它 → 查 hash → CANCELLED、没成交、我们没撤：post-only 会成交 / 余额不足
        let (_, _) = s.on_open_orders(&[], t0() + Duration::seconds(4));
        let acts = s.on_tick(t0() + Duration::seconds(4));
        assert_eq!(
            acts,
            vec![IoAction::QueryHash {
                client_id: 1,
                hash: "0xaa".into()
            }]
        );
        let (r, _) = s.on_order_status(
            1,
            Ok(Some(vo("id1", "0xaa", 0, "CANCELLED"))),
            t0() + Duration::seconds(5),
        );
        assert!(
            matches!(&r[0], ExecReport::Rejected { reason, .. } if reason.starts_with("venue_cancelled"))
        );
    }

    #[test]
    fn orphans_are_cancelled_once() {
        let mut s = st();
        let list = [
            vo("77", "0xzz", 0, "OPEN"),
            VenueOrder {
                token_id: "999".into(), // 不是我们管理的 token
                ..vo("78", "0xyy", 0, "OPEN")
            },
        ];
        let (_, acts) = s.on_open_orders(&list, t0());
        assert_eq!(
            acts,
            vec![IoAction::RemoveOrphans {
                ids: vec!["77".into()]
            }]
        );
        // 2 秒后的下一轮：撤单请求还在途，不重复发
        let (_, acts) = s.on_open_orders(&list, t0() + Duration::seconds(2));
        assert!(acts.is_empty());
        // 10 秒后仍在：再撤一次
        let (_, acts) = s.on_open_orders(&list, t0() + Duration::seconds(11));
        assert_eq!(acts.len(), 1);
    }

    #[test]
    fn balance_guard() {
        let mut s = st();
        s.set_baseline("m", 0, 0);
        placed(&mut s, 1, "0xaa");
        s.on_open_orders(&[vo("id1", "0xaa", 10 * WEI, "OPEN")], t0());
        // 链上与账本一致
        assert!(s.on_balances("m", 100, 10 * WEI, 0).is_none());
        // 节点落后（区块回退）或卡在同一区块：丢弃，不计入对不上的次数
        assert!(s.on_balances("m", 99, 0, 0).is_none());
        for _ in 0..5 {
            assert!(s.on_balances("m", 100, 0, 0).is_none());
        }
        // 连续 3 次对不上（例如手动卖出了）→ 熔断，只报一次
        assert!(s.on_balances("m", 101, 4 * WEI, 0).is_none());
        assert!(s.on_balances("m", 102, 4 * WEI, 0).is_none());
        assert!(s.on_balances("m", 103, 4 * WEI, 0).is_some());
        assert!(s.on_balances("m", 104, 4 * WEI, 0).is_none());
    }

    #[test]
    fn cancel_before_ack_waits_for_ack() {
        let mut s = st();
        track(&mut s, 1, "0xaa");
        let (r, a) = s.on_cancel(1, "m", t0());
        assert!(r.is_empty() && a.is_empty());
        let (r, a) = s.on_placed(
            1,
            Ok(CreateResult {
                order_id: "9".into(),
                order_hash: "0xaa".into(),
            }),
            t0(),
        );
        assert!(matches!(r[0], ExecReport::Accepted { .. }));
        assert_eq!(
            a,
            vec![IoAction::RemoveIds {
                client_ids: vec![1],
                ids: vec!["9".into()]
            }]
        );
    }

    /// P2-1：结果未知的单查到在簿上、而引擎早就要撤：马上撤
    #[test]
    fn unknown_then_open_with_pending_cancel_is_removed() {
        let mut s = st();
        track(&mut s, 1, "0xaa");
        s.on_placed(1, Err(RestError::Transport("timeout".into())), t0());
        s.on_cancel(1, "m", t0());
        s.on_tick(t0());
        let (r, a) = s.on_order_status(1, Ok(Some(vo("id1", "0xaa", 0, "OPEN"))), t0());
        assert!(matches!(r[0], ExecReport::Accepted { .. }));
        assert!(matches!(a[..], [IoAction::RemoveIds { .. }]), "{a:?}");
    }

    /// 同一张单撤单请求在途时，引擎重发撤单不会再发一次
    #[test]
    fn duplicate_cancels_are_deduplicated_while_in_flight() {
        let mut s = st();
        placed(&mut s, 1, "0xaa");
        let (_, a) = s.on_cancel(1, "m", t0());
        assert_eq!(a.len(), 1);
        let (_, a) = s.on_cancel(1, "m", t0());
        assert!(a.is_empty());
        // 请求丢了（超时没回来）：兜底改为查单
        let acts = s.on_tick(t0() + Duration::seconds(IN_FLIGHT_TIMEOUT_SECS + 1));
        assert!(matches!(acts[..], [IoAction::QueryHash { .. }]), "{acts:?}");
    }

    #[test]
    fn untracked_cancel_is_definitely_gone() {
        let mut s = st();
        let (r, _) = s.on_cancel(42, "m", t0());
        assert!(matches!(
            r[0],
            ExecReport::CancelRejected { gone: true, .. }
        ));
    }

    /// 本地假服务器：处理函数拿到请求头（含请求行）和请求体。
    async fn mock_http_full(handler: fn(&str, &str) -> (u16, String)) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    return;
                };
                tokio::spawn(async move {
                    let mut buf = Vec::new();
                    let mut chunk = [0u8; 4096];
                    let (head_end, len) = loop {
                        let n = sock.read(&mut chunk).await.unwrap_or(0);
                        if n == 0 {
                            return;
                        }
                        buf.extend_from_slice(&chunk[..n]);
                        if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            let head = String::from_utf8_lossy(&buf[..i]).to_lowercase();
                            let len = head
                                .lines()
                                .find_map(|l| l.strip_prefix("content-length:"))
                                .and_then(|v| v.trim().parse::<usize>().ok())
                                .unwrap_or(0);
                            break (i + 4, len);
                        }
                    };
                    while buf.len() < head_end + len {
                        let n = sock.read(&mut chunk).await.unwrap_or(0);
                        if n == 0 {
                            break;
                        }
                        buf.extend_from_slice(&chunk[..n]);
                    }
                    let head = String::from_utf8_lossy(&buf[..head_end]).to_lowercase();
                    let body = String::from_utf8_lossy(&buf[head_end..]).to_string();
                    let (status, text) = handler(&head, &body);
                    let resp = format!(
                        "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{text}",
                        text.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });
        format!("http://{addr}")
    }

    fn jwt_rest(base: String) -> PredictRest {
        let cfg = PredictConfig {
            base_url: base,
            use_jwt: true,
            api_key_env: "PREMATCH_TEST_NO_SUCH_KEY".into(),
            ..Default::default()
        };
        PredictRest::new(cfg, Some(Arc::new(Wallet::from_hex(TEST_KEY).unwrap()))).unwrap()
    }

    fn plain_rest(base: String) -> PredictRest {
        let cfg = PredictConfig {
            base_url: base,
            use_jwt: false,
            api_key_env: "PREMATCH_TEST_NO_SUCH_KEY".into(),
            ..Default::default()
        };
        PredictRest::new(cfg, None).unwrap()
    }

    /// 授权额度走 eth_call：没授权是 0，“无限授权”按最大值算
    #[tokio::test]
    async fn allowance_is_read_over_rpc() {
        static CALLS: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
        fn handler(_head: &str, body: &str) -> (u16, String) {
            assert!(body.contains("0xdd62ed3e"), "{body}");
            let n = CALLS.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let word = if n == 0 {
                "0".repeat(64)
            } else {
                "f".repeat(64)
            };
            (
                200,
                format!(r#"{{"jsonrpc":"2.0","id":1,"result":"0x{word}"}}"#),
            )
        }
        let base = mock_http_full(handler).await;
        let cfg = PredictConfig {
            rpc_url: base,
            api_key_env: "PREMATCH_TEST_NO_SUCH_KEY".into(),
            ..Default::default()
        };
        let rest = PredictRest::new(cfg, None).unwrap();
        let owner = [1u8; 20];
        let spender = [2u8; 20];
        let usdt = "0x55d398326f99059fF775485246999027B3197955";
        assert_eq!(
            rest.erc20_allowance(usdt, &owner, &spender).await.unwrap(),
            0
        );
        assert_eq!(
            rest.erc20_allowance(usdt, &owner, &spender).await.unwrap(),
            u128::MAX
        );
    }

    /// 读接口撞了 429：之后的读请求等窗口重置再发，不接着撞
    #[tokio::test]
    async fn reads_wait_for_the_rate_window_after_a_429() {
        static CALLS: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
        fn handler(_head: &str, _body: &str) -> (u16, String) {
            if CALLS.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                return (
                    429,
                    r#"{"success":false,"message":"Too Many Requests"}"#.into(),
                );
            }
            (200, r#"{"success":true,"data":[],"cursor":null}"#.into())
        }
        let rest = plain_rest(mock_http_full(handler).await);
        assert!(rest.read_wait().is_none());
        let e = rest.open_orders().await.unwrap_err();
        assert_eq!(e.status(), Some(429));
        let w = rest.read_wait().expect("429 之后要等");
        assert!(w <= std::time::Duration::from_millis(1000), "{w:?}");
        let t = std::time::Instant::now();
        rest.open_orders().await.unwrap();
        assert!(
            t.elapsed() >= std::time::Duration::from_millis(800),
            "没有等窗口重置：{:?}",
            t.elapsed()
        );
        // 响应头说还有余量：不等
        rest.rate.lock().unwrap().insert(
            RateFamily::Read,
            RateState {
                remaining: Some(5),
                reset_at: Some(Utc::now() + Duration::seconds(30)),
            },
        );
        assert!(rest.read_wait().is_none());
    }

    /// 挂单列表翻页：游标原地打转、或页数超过上限，都是错误，不能当成完整列表
    #[tokio::test]
    async fn open_orders_paging_that_never_ends_is_an_error() {
        fn same_cursor(_head: &str, _body: &str) -> (u16, String) {
            (
                200,
                r#"{"success":true,"data":[{}],"cursor":"same"}"#.into(),
            )
        }
        let rest = plain_rest(mock_http_full(same_cursor).await);
        let e = rest.open_orders().await.unwrap_err();
        assert!(e.to_string().contains("游标"), "{e}");
        static PAGE: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
        fn endless(_head: &str, _body: &str) -> (u16, String) {
            let n = PAGE.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            (
                200,
                format!(r#"{{"success":true,"data":[{{}}],"cursor":"c{n}"}}"#),
            )
        }
        let rest = plain_rest(mock_http_full(endless).await);
        let e = rest.open_orders().await.unwrap_err();
        assert!(e.to_string().contains("页"), "{e}");
    }

    /// 登录失败时，排队等同一把锁的请求一起失败，不再一个接一个地重新登录（每次都要等超时）
    #[tokio::test]
    async fn a_failed_login_is_shared_by_the_requests_queued_behind_it() {
        static LOGINS: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
        fn handler(head: &str, _body: &str) -> (u16, String) {
            if head.contains("/v1/auth") {
                LOGINS.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                std::thread::sleep(std::time::Duration::from_millis(100));
                return (500, r#"{"success":false,"message":"down"}"#.into());
            }
            (401, r#"{"success":false,"message":"Unauthorized"}"#.into())
        }
        let rest = Arc::new(jwt_rest(mock_http_full(handler).await));
        *rest.jwt.write().await = Some(("expired".into(), Utc::now() - Duration::hours(25)));
        let tasks: Vec<_> = (0..5)
            .map(|_| {
                let r = rest.clone();
                tokio::spawn(async move { r.open_orders().await })
            })
            .collect();
        for t in tasks {
            assert!(t.await.unwrap().is_err());
        }
        assert_eq!(
            LOGINS.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "每个排队的请求都重新登录了一次"
        );
    }

    /// 刚登录不久会话就被顶掉：整批撤单 401 不能直接拆批、把每一张好单都当成“不属于这个账户”。
    /// 先重新登录确认，再撤
    #[tokio::test]
    async fn batch_cancel_with_an_invalidated_fresh_session_relogs_instead_of_marking_all_invalid()
    {
        fn handler(head: &str, body: &str) -> (u16, String) {
            if head.starts_with("get /v1/auth/message") {
                return (200, r#"{"success":true,"data":{"message":"hello"}}"#.into());
            }
            if head.starts_with("post /v1/auth") {
                return (
                    200,
                    r#"{"success":true,"data":{"token":"new-token"}}"#.into(),
                );
            }
            if !head.contains("bearer new-token") {
                return (401, r#"{"success":false,"message":"Unauthorized"}"#.into());
            }
            let v: Value = serde_json::from_str(body).unwrap();
            let ids = v["data"]["ids"].clone();
            (
                200,
                json!({"success": true, "removed": ids, "noop": []}).to_string(),
            )
        }
        let rest = jwt_rest(mock_http_full(handler).await);
        // 2 秒前刚登录过（请求里不会因为 401 自动重新登录），但这个会话已经失效
        *rest.jwt.write().await = Some(("old-token".into(), Utc::now() - Duration::seconds(2)));
        let ids: Vec<String> = (0..4).map(|i| format!("ok{i}")).collect();
        let r = rest.remove_orders_split(&ids, None).await.unwrap();
        assert!(r.invalid.is_empty(), "好单被当成了无效：{:?}", r.invalid);
        assert_eq!(r.removed.len(), 4, "{r:?}");
    }

    /// 拉不到自己的挂单超过 30 秒：通知引擎暂停报价（只通知一次），恢复后再通知
    #[test]
    fn open_order_poll_failures_pause_quoting_after_thirty_seconds() {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let t = t0();
        let mut h = OpenOrdersHealth::new(t);
        let err = RestError::Transport("timeout".into());
        h.failed(t + Duration::seconds(10), &err, &tx);
        assert!(rx.try_recv().is_err(), "10 秒还不用暂停");
        h.failed(t + Duration::seconds(31), &err, &tx);
        assert!(matches!(
            rx.try_recv(),
            Ok(Event::VenueHealth { healthy: false, .. })
        ));
        h.failed(t + Duration::seconds(40), &err, &tx);
        assert!(rx.try_recv().is_err(), "只通知一次");
        h.ok(t + Duration::seconds(45), &tx);
        assert!(matches!(
            rx.try_recv(),
            Ok(Event::VenueHealth { healthy: true, .. })
        ));
        h.ok(t + Duration::seconds(47), &tx);
        assert!(rx.try_recv().is_err());
    }

    /// 后台任务 panic：熔断所有市场；正常结束（例如比赛开始后不再拉盘口）不算
    #[tokio::test]
    async fn a_background_task_that_panics_halts_everything() {
        let (tx, mut rx) = mpsc::unbounded_channel();
        spawn_watched("正常结束", tx.clone(), async {});
        spawn_watched("出错", tx.clone(), async {
            panic!("测试用的 panic");
        });
        let ev = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await
            .expect("应该收到熔断")
            .unwrap();
        match ev {
            Event::Halt {
                market: None,
                reason,
                ..
            } => assert!(reason.contains("出错"), "{reason}"),
            other => panic!("{other:?}"),
        }
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(200), rx.recv())
                .await
                .is_err(),
            "正常结束的任务不该触发熔断"
        );
    }

    /// 在途请求超时后又发了新请求：旧请求的回执晚到时要认得出来、丢掉
    #[test]
    fn a_late_reply_to_a_superseded_request_is_recognised() {
        let mut s = st();
        placed(&mut s, 1, "0xaa");
        let t = t0() + Duration::seconds(10);
        s.on_open_orders(&[], t);
        assert!(queries(&s.on_tick(t), 1));
        let first = s.op_of(1).unwrap();
        // 一直没回来：超时后重新查
        let later = t + Duration::seconds(IN_FLIGHT_TIMEOUT_SECS + 1);
        assert!(queries(&s.on_tick(later), 1));
        let second = s.op_of(1).unwrap();
        assert!(second > first);
        assert!(!s.is_current(1, first), "旧请求的回执要丢掉");
        assert!(s.is_current(1, second));
        assert_eq!(s.current_ids(&[1, 1], &[first, second]), vec![1]);
    }

    /// 超时要比最慢的正常请求长：撤单等限流重置（重试两次），每次请求还可能先重新登录
    #[test]
    fn in_flight_timeout_outlasts_the_slowest_legitimate_request() {
        let per_try_ms = 4 * HTTP_TIMEOUT_SECS * 1000; // 请求 + 重新登录（两个请求）+ 重发
        let slowest_ms = (REMOVE_429_RETRIES as u64 + 1) * per_try_ms
            + REMOVE_429_RETRIES as u64 * MAX_RATE_WAIT_MS;
        assert!(
            (IN_FLIGHT_TIMEOUT_SECS as u64) * 1000 > slowest_ms + 30_000,
            "最慢的正常撤单要 {slowest_ms} 毫秒"
        );
    }

    /// 下单的任务异常退出、结果一直没回来：不能永远停在“下单中”，按 hash 去查
    #[test]
    fn a_placement_that_never_returns_is_resolved_by_query() {
        let mut s = st();
        track(&mut s, 1, "0xaa");
        assert!(s.on_tick(t0() + Duration::seconds(60)).is_empty());
        let acts = s.on_tick(t0() + Duration::seconds(PLACING_TIMEOUT_SECS + 1));
        assert!(queries(&acts, 1), "{acts:?}");
        assert_eq!(s.tracked[&1].state, TState::Unknown);
    }

    /// 下单请求拖了很久（排队、重新登录）：按 hash 查到的 404 不能让它被当成“没下成”而丢掉，
    /// 等回执到了照常接上；回执证实订单存在后，之前的 404 计数清零
    #[test]
    fn a_slow_placement_is_not_given_up_before_its_reply_arrives() {
        let mut s = st();
        track(&mut s, 1, "0xaa");
        let mut t = t0() + Duration::seconds(PLACING_TIMEOUT_SECS + 1);
        assert!(queries(&s.on_tick(t), 1));
        for _ in 0..5 {
            let (r, _) = s.on_order_status(1, Ok(None), t);
            assert!(r.is_empty(), "回执未到就下结论：{r:?}");
            t += Duration::seconds(5);
            s.on_tick(t);
        }
        assert!(s.tracked.contains_key(&1));
        let (r, _) = s.on_placed(
            1,
            Ok(CreateResult {
                order_id: "id1".into(),
                order_hash: "0xaa".into(),
            }),
            t,
        );
        assert!(matches!(&r[..], [ExecReport::Accepted { .. }]), "{r:?}");
        assert_eq!(s.tracked[&1].state, TState::Open);
        // 之前就算有过 404，回执到了也作废：之后一次假 404 不能把活单当成已撤
        s.tracked.get_mut(&1).unwrap().not_found = 2;
        let mut s2 = st();
        track(&mut s2, 2, "0xbb");
        s2.tracked.get_mut(&2).unwrap().not_found = 2;
        s2.on_placed(
            2,
            Ok(CreateResult {
                order_id: "id2".into(),
                order_hash: "0xbb".into(),
            }),
            t,
        );
        let (r, _) = s2.on_order_status(2, Ok(None), t + Duration::seconds(2));
        assert!(!has_cancelled(&r, 2), "{r:?}");
    }

    /// 已经不跟踪的单却收到下单成功的回执：马上撤掉（它在簿上、没人记账）
    #[test]
    fn a_success_reply_for_an_untracked_order_cancels_it() {
        let mut s = st();
        let (r, acts) = s.on_placed(
            9,
            Ok(CreateResult {
                order_id: "id9".into(),
                order_hash: "0x99".into(),
            }),
            t0(),
        );
        assert!(r.is_empty());
        assert!(
            matches!(&acts[..], [IoAction::RemoveOrphans { ids }] if ids == &vec!["id9".to_string()]),
            "{acts:?}"
        );
    }

    /// 下单任务异常结束（没来得及回执）：也会回一个“结果未知”
    #[test]
    fn a_placement_task_that_dies_still_replies() {
        let (itx, mut irx) = mpsc::unbounded_channel();
        drop(PlaceReply {
            itx,
            client_id: 5,
            sent: false,
        });
        match irx.try_recv() {
            Ok(Internal::Placed {
                client_id: 5,
                result: Err(e),
            }) => assert!(e.outcome_unknown(), "{e}"),
            _ => panic!("没有收到“结果未知”的回执"),
        }
        let (itx, mut irx) = mpsc::unbounded_channel();
        PlaceReply {
            itx,
            client_id: 6,
            sent: false,
        }
        .send(Err(RestError::Transport("x".into())));
        assert!(irx.try_recv().is_ok());
        assert!(irx.try_recv().is_err(), "只回一次");
    }

    /// 启动时的成本：Predict 记的持仓数量和链上对不上（索引落后）时不能拿它的均价算
    #[test]
    fn startup_cost_needs_the_position_amount_to_match_the_chain() {
        let pos: HashMap<String, (u128, Option<f64>)> = HashMap::from([
            ("111".to_string(), (100 * WEI, Some(0.10))),
            ("222".to_string(), (40 * WEI, None)),
        ]);
        let close = |x: Option<f64>, y: f64| x.is_some_and(|x| (x - y).abs() < 1e-9);
        assert!(close(position_cost(&pos, "111", 100 * WEI), 10.0));
        assert_eq!(
            position_cost(&pos, "111", 150 * WEI),
            None,
            "链上 150 股，Predict 还记着 100 股"
        );
        assert_eq!(position_cost(&pos, "222", 40 * WEI), None, "没有均价");
        assert_eq!(position_cost(&pos, "333", 5 * WEI), None);
        assert_eq!(position_cost(&pos, "333", 0), Some(0.0));
    }

    /// 极简 HTTP 服务器：每个连接只处理一个请求，按 `handler(请求体)` 回 (状态码, JSON)。
    async fn mock_http(handler: fn(&str) -> (u16, String)) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    return;
                };
                tokio::spawn(async move {
                    let mut buf = Vec::new();
                    let mut chunk = [0u8; 4096];
                    let (head_end, len) = loop {
                        let n = sock.read(&mut chunk).await.unwrap_or(0);
                        if n == 0 {
                            return;
                        }
                        buf.extend_from_slice(&chunk[..n]);
                        if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            let head = String::from_utf8_lossy(&buf[..i]).to_lowercase();
                            let len = head
                                .lines()
                                .find_map(|l| l.strip_prefix("content-length:"))
                                .and_then(|v| v.trim().parse::<usize>().ok())
                                .unwrap_or(0);
                            break (i + 4, len);
                        }
                    };
                    while buf.len() < head_end + len {
                        let n = sock.read(&mut chunk).await.unwrap_or(0);
                        if n == 0 {
                            break;
                        }
                        buf.extend_from_slice(&chunk[..n]);
                    }
                    let body = String::from_utf8_lossy(&buf[head_end..]).to_string();
                    let (status, text) = handler(&body);
                    let resp = format!(
                        "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{text}",
                        text.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });
        format!("http://{addr}")
    }

    #[tokio::test]
    async fn batch_remove_401_is_split_to_find_the_bad_id() {
        // 官方行为：一批里有一个不属于我们的 id，整批 401
        fn handler(body: &str) -> (u16, String) {
            let v: Value = serde_json::from_str(body).unwrap();
            let ids: Vec<String> = v["data"]["ids"]
                .as_array()
                .unwrap()
                .iter()
                .map(|x| x.as_str().unwrap().to_string())
                .collect();
            if ids.iter().any(|i| i.starts_with("bad")) {
                return (401, r#"{"success":false,"message":"Unauthorized"}"#.into());
            }
            (
                200,
                serde_json::json!({"success": true, "removed": ids, "noop": []}).to_string(),
            )
        }
        let base = mock_http(handler).await;
        let cfg = PredictConfig {
            base_url: base,
            use_jwt: false,
            api_key_env: "PREMATCH_TEST_NO_SUCH_KEY".into(),
            ..Default::default()
        };
        let rest = PredictRest::new(cfg, None).unwrap();
        let mut ids: Vec<String> = (0..7).map(|i| format!("ok{i}")).collect();
        ids.insert(3, "bad1".into());
        ids.push("bad2".into());
        let r = rest.remove_orders_split(&ids, None).await.unwrap();
        let mut removed = r.removed.clone();
        removed.sort();
        assert_eq!(
            removed,
            (0..7).map(|i| format!("ok{i}")).collect::<Vec<_>>()
        );
        let mut invalid = r.invalid.clone();
        invalid.sort();
        assert_eq!(invalid, vec!["bad1".to_string(), "bad2".to_string()]);
        // 全是好 id：一次搞定
        let r = rest.remove_orders_split(&ids[..2], None).await.unwrap();
        assert_eq!(r.removed.len(), 2);
        assert!(r.invalid.is_empty());
    }

    /// 启动清残单后复查：我们的 token 上还有挂单（例如撤单 401 没撤掉）就拒绝启动
    #[tokio::test]
    async fn startup_refuses_to_continue_with_leftover_orders_still_open() {
        fn handler(_body: &str) -> (u16, String) {
            let order = |id: &str, token: &str| {
                serde_json::json!({
                    "id": id,
                    "order": {"hash": format!("0x{id}"), "tokenId": token},
                    "amount": "1000000000000000000",
                    "amountFilled": "0",
                    "status": "OPEN"
                })
            };
            (
                200,
                serde_json::json!({
                    "success": true,
                    "data": [order("77", "111"), order("88", "999")]
                })
                .to_string(),
            )
        }
        let base = mock_http(handler).await;
        let cfg = PredictConfig {
            base_url: base,
            use_jwt: false,
            api_key_env: "PREMATCH_TEST_NO_SUCH_KEY".into(),
            ..Default::default()
        };
        let rest = PredictRest::new(cfg, None).unwrap();
        // 111 是我们管理的 token：还挂着 → 不能启动，报错里带订单 id
        let ours: HashMap<String, MarketId> = [("111".to_string(), "m".to_string())].into();
        let err = ensure_no_leftovers(&rest, &ours, 1).await.unwrap_err();
        assert!(err.to_string().contains("77"), "{err}");
        assert!(
            !err.to_string().contains("88"),
            "别的 token 上的单不归我们管：{err}"
        );
        // 我们的 token 上没有挂单：通过
        let other: HashMap<String, MarketId> = [("222".to_string(), "m".to_string())].into();
        ensure_no_leftovers(&rest, &other, 0).await.unwrap();
        // 停用市场的 token（999）合进来以后，它上面的单也算遗留挂单
        let disabled: HashMap<String, MarketId> = [("999".to_string(), "off".to_string())].into();
        let err = ensure_no_leftovers(&rest, &merged_tokens(&other, &disabled), 0)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("88"), "{err}");
    }
}
