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
use std::collections::{HashMap, HashSet};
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
        let mut bytes = hex::decode(h).context("私钥不是十六进制")?;
        let key = SigningKey::from_slice(&bytes).map_err(|_| anyhow!("私钥非法"));
        bytes.zeroize();
        let key = key?;
        let address = address_of(key.verifying_key());
        Ok(Self { key, address })
    }

    /// 从环境变量读私钥，读完立即清零字符串。
    pub fn from_env(var: &str) -> Result<Self> {
        let mut key =
            std::env::var(var).with_context(|| format!("环境变量 {var} 未设置（私钥）"))?;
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

/// A 计价的报价（已在 tick 网格上）→ token 价格的 wei。按 tick 网格取整，避免浮点误差。
pub fn price_to_wei(price: f64, tick: f64) -> Result<u128> {
    if !(price > 0.0 && price < 1.0) {
        bail!("价格越界: {price}");
    }
    let tick_wei = (tick * 1e18).round() as u128;
    let ticks = (price / tick).round() as u128;
    Ok(ticks * tick_wei)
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

/// salt：官方要求小于 2^63（SDK 用小于 2^31 的随机数）。用系统随机数。
pub fn new_salt() -> u64 {
    match getrandom::u64() {
        Ok(v) => v >> 1,
        // 系统随机数不可用的极端情况：退回时间 + 计数器（同进程内仍唯一）
        Err(_) => {
            static C: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
            let n = C.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            ((Utc::now().timestamp_nanos_opt().unwrap_or(0) as u64) ^ (n << 32)) >> 1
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

/// 严格解析 eth_call 返回的 uint256：必须是 32 字节的十六进制，缺失/空/null 一律报错
/// （以前把缺失当成 0，一次异常响应就会“造”出一笔卖出成交）。
pub fn parse_uint_result(v: &Value) -> Result<u128> {
    if let Some(err) = v.get("error") {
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
                *status >= 500 || code == "create_order_duplicate_order"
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
pub fn parse_orderbook(v: &Value, now: DateTime<Utc>) -> L2Book {
    let root = v.get("data").unwrap_or(v);
    let levels = |x: Option<&Value>| -> Vec<(f64, f64)> {
        let Some(Value::Array(items)) = x else {
            return vec![];
        };
        items
            .iter()
            .filter_map(|it| match it {
                Value::Array(pair) if pair.len() >= 2 => Some((num(&pair[0])?, num(&pair[1])?)),
                _ => None,
            })
            .collect()
    };
    let ts = root
        .get("updateTimestampMs")
        .and_then(Value::as_i64)
        .and_then(DateTime::from_timestamp_millis)
        .unwrap_or(now);
    let mut book = L2Book::new();
    book.replace(levels(root.get("bids")), levels(root.get("asks")), ts);
    book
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
    pub rejected: Vec<String>,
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

#[derive(Debug, Default)]
struct RateState {
    remaining: Option<u32>,
    reset_at: Option<DateTime<Utc>>,
}

pub struct PredictRest {
    http: reqwest::Client,
    cfg: PredictConfig,
    api_key: Option<String>,
    wallet: Option<Arc<Wallet>>,
    jwt: tokio::sync::RwLock<Option<(String, DateTime<Utc>)>>,
    auth_lock: tokio::sync::Mutex<()>,
    rate: Mutex<RateState>,
}

impl PredictRest {
    pub fn new(cfg: PredictConfig, wallet: Option<Arc<Wallet>>) -> Result<Self> {
        let api_key = std::env::var(&cfg.api_key_env)
            .ok()
            .filter(|s| !s.is_empty());
        Ok(Self {
            http: reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(10))
                .build()?,
            cfg,
            api_key,
            wallet,
            jwt: tokio::sync::RwLock::new(None),
            auth_lock: tokio::sync::Mutex::new(()),
            rate: Mutex::new(RateState::default()),
        })
    }

    fn url(&self, path: &str) -> String {
        format!("{}{}", self.cfg.base_url.trim_end_matches('/'), path)
    }

    fn note_rate_limit(&self, headers: &reqwest::header::HeaderMap) {
        let get = |k: &str| {
            headers
                .get(k)
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.trim().parse::<u32>().ok())
        };
        let mut r = self.rate.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(rem) = get("ratelimit-remaining") {
            r.remaining = Some(rem);
        }
        if let Some(reset) = get("ratelimit-reset") {
            r.reset_at = Some(Utc::now() + Duration::seconds(reset as i64));
        }
    }

    /// 限流额度快用完时，下单要让路给撤单。返回需要等待的时间。
    pub fn place_wait(&self) -> Option<Duration> {
        let r = self.rate.lock().unwrap_or_else(|e| e.into_inner());
        match (r.remaining, r.reset_at) {
            (Some(rem), Some(reset)) if rem <= 5 && reset > Utc::now() => Some(reset - Utc::now()),
            _ => None,
        }
    }

    fn reset_wait(&self) -> std::time::Duration {
        let r = self.rate.lock().unwrap_or_else(|e| e.into_inner());
        r.reset_at
            .map(|t| (t - Utc::now()).to_std().unwrap_or_default())
            .unwrap_or(std::time::Duration::from_secs(1))
            .min(std::time::Duration::from_secs(60))
            + std::time::Duration::from_millis(200)
    }

    async fn send_once(
        &self,
        method: &reqwest::Method,
        path: &str,
        body: Option<&Value>,
    ) -> Result<(u16, String), RestError> {
        let mut req = self.http.request(method.clone(), self.url(path));
        if let Some(k) = &self.api_key {
            req = req.header(self.cfg.api_key_header.as_str(), k);
        }
        if let Some((jwt, _)) = self.jwt.read().await.as_ref() {
            req = req.bearer_auth(jwt);
        }
        if let Some(b) = body {
            req = req.json(b);
        }
        let resp = req
            .send()
            .await
            .map_err(|e| RestError::Transport(e.without_url().to_string()))?;
        self.note_rate_limit(resp.headers());
        let status = resp.status().as_u16();
        let text = resp
            .text()
            .await
            .map_err(|e| RestError::Transport(e.without_url().to_string()))?;
        Ok((status, text))
    }

    /// 发请求：401 时（JWT 过期）单飞重新登录并重试一次；200 但不是 JSON 视为错误。
    async fn request(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<&Value>,
    ) -> Result<Value, RestError> {
        let mut reauthed = false;
        loop {
            let (status, text) = self.send_once(&method, path, body).await?;
            if status == 401 && !reauthed && self.cfg.use_jwt && self.wallet.is_some() {
                reauthed = true;
                self.reauth().await.map_err(|e| RestError::Status {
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
        let (status, text) = self
            .send_once(&reqwest::Method::GET, &self.cfg.auth_message_path, None)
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
        let (status, text) = self
            .send_once(&reqwest::Method::POST, &self.cfg.auth_path, Some(&body))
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

    /// 单飞重新登录：并发的 401 只触发一次登录。
    async fn reauth(&self) -> Result<()> {
        let before = self.jwt.read().await.as_ref().map(|(_, t)| *t);
        let _g = self.auth_lock.lock().await;
        let now_t = self.jwt.read().await.as_ref().map(|(_, t)| *t);
        if now_t != before {
            return Ok(()); // 别的请求已经刷新过了
        }
        warn!("Predict 返回 401，重新登录");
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
        Ok(parse_orderbook(&v, now))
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

    async fn remove(
        &self,
        path: &str,
        key: &str,
        items: &[String],
    ) -> Result<RemoveResult, RestError> {
        let body = json!({ "data": { key: items } });
        let mut attempt = 0;
        loop {
            match self.request(reqwest::Method::POST, path, Some(&body)).await {
                Err(e) if e.status() == Some(429) && attempt < 2 => {
                    attempt += 1;
                    let wait = self.reset_wait();
                    warn!("撤单被限流，{} 毫秒后重试", wait.as_millis());
                    tokio::time::sleep(wait).await;
                }
                other => return other.map(|v| parse_remove_result(&v)),
            }
        }
    }

    pub async fn remove_orders(&self, ids: &[String]) -> Result<RemoveResult, RestError> {
        self.remove(&self.cfg.cancel_orders_path, "ids", ids).await
    }

    pub async fn remove_orders_by_hash(
        &self,
        hashes: &[String],
    ) -> Result<RemoveResult, RestError> {
        self.remove(&self.cfg.cancel_by_hash_path, "hashes", hashes)
            .await
    }

    /// 当前钱包所有 OPEN 订单（分页）。
    pub async fn open_orders(&self) -> Result<Vec<VenueOrder>, RestError> {
        let mut out = Vec::new();
        let mut after: Option<String> = None;
        for _ in 0..20 {
            let mut path = format!("{}?status=OPEN&first=150", self.cfg.orders_path);
            if let Some(c) = &after {
                path.push_str(&format!("&after={c}"));
            }
            let v = self.request(reqwest::Method::GET, &path, None).await?;
            let page: Vec<VenueOrder> = v
                .get("data")
                .and_then(Value::as_array)
                .map(|a| a.iter().filter_map(parse_venue_order).collect())
                .unwrap_or_default();
            let n = page.len();
            out.extend(page);
            after = v
                .get("cursor")
                .and_then(as_string)
                .filter(|c| !c.is_empty());
            if after.is_none() || n == 0 {
                break;
            }
        }
        Ok(out)
    }

    /// 按 hash 查订单；404 返回 None。
    pub async fn order_by_hash(&self, hash: &str) -> Result<Option<VenueOrder>, RestError> {
        let path = self.cfg.order_by_hash_path.replace("{hash}", hash);
        match self.request(reqwest::Method::GET, &path, None).await {
            Ok(v) => Ok(v.get("data").and_then(parse_venue_order)),
            Err(e) if e.status() == Some(404) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// 某个市场的持仓：token id → (股数 wei, 平均买入价 USD)。
    pub async fn positions(
        &self,
        market_id: &str,
    ) -> Result<HashMap<String, (u128, Option<f64>)>, RestError> {
        let path = format!("{}?marketId={market_id}&first=150", self.cfg.positions_path);
        let v = self.request(reqwest::Method::GET, &path, None).await?;
        let mut out = HashMap::new();
        for row in v
            .get("data")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            let Some(token) = row.pointer("/outcome/onChainId").and_then(as_string) else {
                continue;
            };
            let amount = wei(row.get("amount")).unwrap_or(0);
            let avg = row.get("averageBuyPriceUsd").and_then(num);
            out.insert(token, (amount, avg));
        }
        Ok(out)
    }

    async fn rpc(&self, method: &str, params: Value) -> Result<Value> {
        let body = json!({ "jsonrpc": "2.0", "id": 1, "method": method, "params": params });
        let resp = self
            .http
            .post(&self.cfg.rpc_url)
            .json(&body)
            .send()
            .await
            .map_err(|e| anyhow!("RPC 请求失败: {}", e.without_url()))?
            .error_for_status()
            .map_err(|e| anyhow!("RPC HTTP 错误: {}", e.without_url()))?;
        resp.json()
            .await
            .map_err(|e| anyhow!("RPC 响应不是 JSON: {}", e.without_url()))
    }

    pub async fn block_number(&self) -> Result<u64> {
        parse_block_number(&self.rpc("eth_blockNumber", json!([])).await?)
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
        // 订单簿以 indexSet = 1 的结果计价
        let index_a = oa.get("indexSet").and_then(Value::as_u64);
        let book_outcome = match index_a {
            Some(1) => BookOutcome::A,
            Some(_) => BookOutcome::B,
            None => bail!("{}: 结果缺少 indexSet", self.id),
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
    /// 已发撤单请求
    Cancelling,
    /// 已终结（撤销/成交/过期/作废）：继续观察一段时间，等撤单前已撮合部分的链上结算
    Final,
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
    pub filled_wei: u128,
    pub created_at: DateTime<Utc>,
    pub final_at: Option<DateTime<Utc>>,
    pub next_check: Option<DateTime<Utc>>,
    pub checks: u32,
    /// 已经告诉引擎这张单结束了（Cancelled / Rejected / 成交完）
    pub engine_closed: bool,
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
    pub settle_watch: Duration,
}

/// 新接受的单在 OPEN 列表里缺席超过这么久，才去按 hash 查它的终态。
const OPEN_LIST_GRACE_SECS: i64 = 3;
/// 订单在接单后这么短时间内就被交易所取消、且没有成交：多半是 post-only 会成交、或余额检查失败。
const EARLY_CANCEL_SECS: i64 = 15;
/// 链上余额允许的误差（股）。
const BALANCE_TOLERANCE: f64 = 0.01;

fn fill_report(t: &Tracked, delta_wei: u128, total_wei: u128, now: DateTime<Utc>) -> ExecReport {
    ExecReport::Fill {
        market: t.market.clone(),
        client_id: t.client_id,
        fill_id: format!("{}:{}", t.hash, total_wei),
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

    pub fn track(
        &mut self,
        client_id: u64,
        market: MarketId,
        exec: Execution,
        price: f64,
        hash: String,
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
                filled_wei: 0,
                created_at: now,
                final_at: None,
                next_check: None,
                checks: 0,
                engine_closed: false,
            },
        );
    }

    fn forget(&mut self, client_id: u64) {
        if let Some(t) = self.tracked.remove(&client_id) {
            self.by_hash.remove(&t.hash);
        }
    }

    fn remove_action(t: &Tracked) -> IoAction {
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

    pub fn on_cancel(&mut self, client_id: u64, market: &str) -> (Vec<ExecReport>, Vec<IoAction>) {
        let Some(t) = self.tracked.get_mut(&client_id) else {
            return (
                vec![ExecReport::CancelRejected {
                    market: market.to_string(),
                    client_id,
                    reason: "not found".into(),
                }],
                vec![],
            );
        };
        t.cancel_requested = true;
        match t.state {
            // 下单回执到达后再撤；结果未知的单由按 hash 查询处理
            TState::Placing | TState::Unknown => (vec![], vec![]),
            TState::Open | TState::Cancelling => {
                t.state = TState::Cancelling;
                let a = Self::remove_action(t);
                (vec![], vec![a])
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
    pub fn on_cancel_all(&mut self, market: Option<&str>) -> Vec<IoAction> {
        let mut by_id: Vec<(u64, String)> = Vec::new();
        let mut by_hash: Vec<(u64, String)> = Vec::new();
        for t in self.tracked.values_mut() {
            if market.is_some_and(|m| m != t.market) {
                continue;
            }
            t.cancel_requested = true;
            if matches!(t.state, TState::Open | TState::Cancelling) {
                t.state = TState::Cancelling;
                match &t.order_id {
                    Some(id) => by_id.push((t.client_id, id.clone())),
                    None => by_hash.push((t.client_id, t.hash.clone())),
                }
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
            return (vec![], vec![]);
        };
        let market = t.market.clone();
        match result {
            Ok(r) => {
                if r.order_hash != t.hash {
                    warn!(market = %market, client_id, ours = %t.hash, venue = %r.order_hash, "交易所返回的订单 hash 与本地计算不一致");
                }
                t.order_id = Some(r.order_id.clone());
                t.state = TState::Open;
                let mut actions = vec![];
                if t.cancel_requested {
                    t.state = TState::Cancelling;
                    actions.push(Self::remove_action(t));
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
                t.next_check = Some(now);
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
                    if has(&r.rejected) {
                        // 还在 removal lock 里：订单仍在簿上
                        t.state = TState::Open;
                        reports.push(ExecReport::CancelRejected {
                            market: t.market.clone(),
                            client_id: *cid,
                            reason: "removal_locked".into(),
                        });
                    } else if has(&r.removed) || has(&r.noop) {
                        // removed：已撤；noop：已成交或已撤。都要再按 hash 查一次最终成交量
                        t.state = TState::Final;
                        t.final_at = Some(now);
                        t.next_check = Some(if has(&r.noop) {
                            now
                        } else {
                            now + Duration::seconds(3)
                        });
                        t.checks = 0;
                        if !t.engine_closed {
                            t.engine_closed = true;
                            reports.push(ExecReport::Cancelled {
                                market: t.market.clone(),
                                client_id: *cid,
                            });
                        }
                    } else {
                        t.state = TState::Open;
                        reports.push(ExecReport::CancelRejected {
                            market: t.market.clone(),
                            client_id: *cid,
                            reason: "撤单响应里没有这张单".into(),
                        });
                    }
                }
            }
            Err(e) if e.status() == Some(401) && client_ids.len() > 1 => {
                // 官方：一个 id 不属于我们，整批 401。拆开逐个撤，定位坏的那个
                for cid in client_ids {
                    if let Some(t) = self.tracked.get(cid) {
                        actions.push(Self::remove_action(t));
                    }
                }
            }
            Err(e) if e.status() == Some(401) => {
                // 单个也 401（重新登录后仍然）：按 hash 查它是否还存在
                for cid in client_ids {
                    if let Some(t) = self.tracked.get(cid) {
                        actions.push(IoAction::QueryHash {
                            client_id: *cid,
                            hash: t.hash.clone(),
                        });
                    }
                }
            }
            Err(e) => {
                for cid in client_ids {
                    if let Some(t) = self.tracked.get_mut(cid) {
                        t.state = TState::Open;
                        reports.push(ExecReport::CancelRejected {
                            market: t.market.clone(),
                            client_id: *cid,
                            reason: e.to_string(),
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
    ) {
        let Some(t) = self.tracked.get_mut(&cid) else {
            return;
        };
        if t.order_id.is_none() {
            t.order_id = Some(vo.id.clone());
        }
        if vo.amount_filled > t.filled_wei {
            let delta = vo.amount_filled - t.filled_wei;
            t.filled_wei = vo.amount_filled;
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
        let t = self.tracked.get_mut(&cid).expect("存在");
        match vo.status.as_str() {
            "OPEN" => {
                if t.state == TState::Unknown {
                    t.state = TState::Open;
                    t.next_check = None;
                    reports.push(ExecReport::Accepted {
                        market: t.market.clone(),
                        client_id: cid,
                        venue_id: vo.id.clone(),
                    });
                }
            }
            "FILLED" | "CANCELLED" | "EXPIRED" | "INVALIDATED" => {
                let first_time = t.state != TState::Final;
                if first_time {
                    t.state = TState::Final;
                    t.final_at = Some(now);
                    t.checks = 0;
                }
                if !t.engine_closed {
                    t.engine_closed = true;
                    let early = now - t.created_at <= Duration::seconds(EARLY_CANCEL_SECS);
                    if vo.status != "FILLED" && t.filled_wei == 0 && !t.cancel_requested && early {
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
                        // 成交完（FILLED）也发一次：成交回报已在前面，引擎先记成交再关单，
                        // 避免因舍入留下一点“剩余量”而永远不关
                        reports.push(ExecReport::Cancelled {
                            market: t.market.clone(),
                            client_id: cid,
                        });
                    }
                }
                // 撤单前已撮合的部分可能稍后才结算：在观察期内再查几次
                let watch_until = t.final_at.unwrap_or(now) + self.settle_watch;
                t.next_check =
                    (now < watch_until).then(|| now + Duration::seconds(5 * (1 + t.checks as i64)));
            }
            _ => {}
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
                    self.apply_venue(cid, vo, now, &mut reports);
                }
                None if self.tokens.contains_key(&vo.token_id) => orphans.push(vo.id.clone()),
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
            {
                t.next_check = Some(now);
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
    ) -> Vec<ExecReport> {
        let mut reports = Vec::new();
        let Some(t) = self.tracked.get_mut(&client_id) else {
            return reports;
        };
        t.checks += 1;
        match result {
            Ok(Some(vo)) => {
                t.next_check = None;
                self.apply_venue(client_id, &vo, now, &mut reports);
                if let Some(t) = self.tracked.get_mut(&client_id)
                    && vo.status == "OPEN"
                    && t.cancel_requested
                    && t.state == TState::Open
                {
                    // 结果未知的单查到还在簿上，而引擎早就要撤：撤掉
                    t.state = TState::Cancelling;
                    t.next_check = Some(now + Duration::seconds(2));
                }
            }
            Ok(None) => match t.state {
                TState::Unknown | TState::Placing if t.checks >= 3 => {
                    let market = t.market.clone();
                    self.forget(client_id);
                    reports.push(ExecReport::Rejected {
                        market,
                        client_id,
                        reason: "unknown_place_not_found: 下单结果未知，多次按 hash 查询都不存在，视为未下单".into(),
                    });
                }
                TState::Unknown | TState::Placing => {
                    t.next_check = Some(now + Duration::seconds(3))
                }
                TState::Final => self.forget(client_id),
                _ => {
                    // 应在簿上的单查不到：当作已不存在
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
                }
            },
            Err(e) => {
                debug!(client_id, "按 hash 查单失败：{e}");
                t.next_check = Some(now + Duration::seconds(5));
            }
        }
        reports
    }

    /// 定时：到期的按 hash 查询、需要补发的撤单、观察期结束的清理。
    pub fn on_tick(&mut self, now: DateTime<Utc>) -> Vec<IoAction> {
        let mut out = Vec::new();
        let mut drop_ids = Vec::new();
        for t in self.tracked.values_mut() {
            if t.state == TState::Final
                && t.next_check.is_none()
                && t.final_at.is_some_and(|f| now - f > self.settle_watch)
            {
                drop_ids.push(t.client_id);
                continue;
            }
            if t.next_check.is_some_and(|c| c <= now) {
                t.next_check = None;
                if t.state == TState::Cancelling && t.cancel_requested && t.checks > 0 {
                    out.push(Self::remove_action(t));
                } else {
                    out.push(IoAction::QueryHash {
                        client_id: t.client_id,
                        hash: t.hash.clone(),
                    });
                }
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
            .is_some_and(|last| block < *last)
        {
            return None; // 节点落后：丢弃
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
        result: Result<RemoveResult, RestError>,
    },
    OpenOrders(Result<Vec<VenueOrder>, RestError>),
    OrderStatus {
        client_id: u64,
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

    pub fn build_order(
        &self,
        m: &PredictMarket,
        exec: Execution,
        quote_price: f64,
        size: f64,
        expires_at: DateTime<Utc>,
    ) -> Result<(Value, String)> {
        let token_price = exec.token_price(quote_price);
        let price_wei = price_to_wei(token_price, m.tick)?;
        let qty_wei = shares_to_wei(size);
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
        signed_order_body(
            &self.wallet,
            self.chain_id,
            &exchange,
            &order,
            amounts.price_per_share,
            &self.opts,
        )
    }

    /// 读某个市场在同一区块的 A/B 余额。
    async fn read_balances(
        rest: &PredictRest,
        contracts: &Contracts,
        maker: &Address,
        m: &PredictMarket,
    ) -> Result<(u64, u128, u128)> {
        let ct = contracts.conditional_tokens(m.neg_risk, m.yield_bearing);
        let block = rest.block_number().await?;
        let a = rest
            .erc1155_balance_at(ct, maker, &m.token_a, block)
            .await?;
        let b = rest
            .erc1155_balance_at(ct, maker, &m.token_b, block)
            .await?;
        Ok((block, a, b))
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
            return Ok(());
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
        // 遗留挂单：上次运行崩溃/被杀留下的单，一律撤掉
        let open = self
            .rest
            .open_orders()
            .await
            .map_err(|e| anyhow!("读取 Predict 挂单失败：{e}"))?;
        let leftovers: Vec<String> = open
            .iter()
            .filter(|o| self.state.tokens.contains_key(&o.token_id))
            .map(|o| o.id.clone())
            .collect();
        if !leftovers.is_empty() {
            warn!(n = leftovers.len(), "发现上次运行遗留的挂单，先全部撤掉");
            for chunk in leftovers.chunks(REMOVE_BATCH) {
                let r = self
                    .rest
                    .remove_orders(chunk)
                    .await
                    .map_err(|e| anyhow!("撤销遗留挂单失败：{e}"))?;
                if !r.rejected.is_empty() {
                    bail!(
                        "有 {} 张遗留挂单暂时撤不掉（removal lock），请稍后重启",
                        r.rejected.len()
                    );
                }
            }
        }
        // 持仓：链上余额为准，成本用 Predict 的平均买入价
        for id in &ids {
            let m = self.markets[id].clone();
            let (_, a, b) =
                Self::read_balances(&self.rest, &self.contracts, &self.maker, &m).await?;
            self.state.set_baseline(id, a, b);
            if a == 0 && b == 0 {
                continue;
            }
            let pos = self
                .rest
                .positions(&m.market_id)
                .await
                .map_err(|e| anyhow!("{id}: 读取持仓失败：{e}"))?;
            let cost_of = |token: &str, amount: u128| -> Option<f64> {
                if amount == 0 {
                    return Some(0.0);
                }
                pos.get(token)
                    .and_then(|(_, avg)| *avg)
                    .map(|avg| avg * amount as f64 / WEI as f64)
            };
            match (cost_of(&m.token_a, a), cost_of(&m.token_b, b)) {
                (Some(ca), Some(cb)) => {
                    let _ = ev_tx.send(Event::PositionSync {
                        market: id.clone(),
                        a: a as f64 / WEI as f64,
                        b: b as f64 / WEI as f64,
                        cost: ca + cb,
                    });
                }
                _ => {
                    let _ = ev_tx.send(Event::Halt {
                        market: Some(id.clone()),
                        reason: format!(
                            "链上有持仓（A {:.2} / B {:.2}）但拿不到平均成本，无法计算风险，请人工处理",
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

    fn spawn_io(
        &self,
        a: IoAction,
        itx: &mpsc::UnboundedSender<Internal>,
        cancel_permits: &Arc<Semaphore>,
        read_permits: &Arc<Semaphore>,
    ) {
        if self.dry_run {
            match a {
                IoAction::RemoveIds { client_ids, ids } => {
                    info!(?ids, "[dry-run] 撤单");
                    let _ = itx.send(Internal::Removed {
                        client_ids,
                        result: Ok(RemoveResult {
                            removed: ids,
                            ..Default::default()
                        }),
                    });
                }
                IoAction::RemoveHashes { client_ids, hashes } => {
                    info!(?hashes, "[dry-run] 撤单");
                    let _ = itx.send(Internal::Removed {
                        client_ids,
                        result: Ok(RemoveResult {
                            removed: hashes,
                            ..Default::default()
                        }),
                    });
                }
                _ => {}
            }
            return;
        }
        let rest = self.rest.clone();
        let itx = itx.clone();
        match a {
            IoAction::RemoveIds { client_ids, ids } => {
                let permits = cancel_permits.clone();
                tokio::spawn(async move {
                    let _p = permits.acquire_owned().await;
                    let result = rest.remove_orders(&ids).await;
                    let _ = itx.send(Internal::Removed { client_ids, result });
                });
            }
            IoAction::RemoveHashes { client_ids, hashes } => {
                let permits = cancel_permits.clone();
                tokio::spawn(async move {
                    let _p = permits.acquire_owned().await;
                    let result = rest.remove_orders_by_hash(&hashes).await;
                    let _ = itx.send(Internal::Removed { client_ids, result });
                });
            }
            IoAction::RemoveOrphans { ids } => {
                let permits = cancel_permits.clone();
                tokio::spawn(async move {
                    let _p = permits.acquire_owned().await;
                    match rest.remove_orders(&ids).await {
                        Ok(r) => info!(
                            removed = r.removed.len(),
                            noop = r.noop.len(),
                            rejected = r.rejected.len(),
                            "已撤销账本外的挂单"
                        ),
                        Err(e) => error!("撤销账本外的挂单失败：{e}"),
                    }
                });
            }
            IoAction::QueryHash { client_id, hash } => {
                let permits = read_permits.clone();
                tokio::spawn(async move {
                    let _p = permits.acquire_owned().await;
                    let result = rest.order_by_hash(&hash).await;
                    let _ = itx.send(Internal::OrderStatus { client_id, result });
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
        // 自家盘口（并发拉取，直接发给引擎）
        {
            let rest = self.rest.clone();
            let markets: Vec<PredictMarket> = self.markets.values().cloned().collect();
            let ev_tx = ev_tx.clone();
            let mut tick = every(self.cfg.book_poll_every);
            tokio::spawn(async move {
                let mut last_err: HashMap<MarketId, DateTime<Utc>> = HashMap::new();
                loop {
                    tick.tick().await;
                    let live: Vec<&PredictMarket> = markets.iter().filter(|m| active(m)).collect();
                    let results = futures_util::future::join_all(
                        live.iter()
                            .map(|m| rest.orderbook(&m.market_id, Utc::now())),
                    )
                    .await;
                    for (m, r) in live.iter().zip(results) {
                        match r {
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
                                if last_err
                                    .get(&m.id)
                                    .is_none_or(|t| now - *t > Duration::minutes(1))
                                {
                                    last_err.insert(m.id.clone(), now);
                                    warn!(market = %m.id, "拉取 Predict 盘口失败：{e}");
                                }
                            }
                        }
                    }
                }
            });
        }
        // 市场状态
        {
            let rest = self.rest.clone();
            let markets: Vec<PredictMarket> = self.markets.values().cloned().collect();
            let ev_tx = ev_tx.clone();
            let post_only = self.opts.post_only;
            let mut tick = every(self.cfg.market_poll_every);
            tokio::spawn(async move {
                loop {
                    tick.tick().await;
                    for m in markets.iter().filter(|m| active(m)) {
                        match rest.market(&m.market_id).await {
                            Ok(v) => {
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
                            Err(e) => debug!(market = %m.id, "读取市场状态失败：{e}"),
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
            tokio::spawn(async move {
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
            tokio::spawn(async move {
                loop {
                    tick.tick().await;
                    for m in markets
                        .iter()
                        .filter(|m| Utc::now() < m.start + Duration::hours(3))
                    {
                        match Self::read_balances(&rest, &contracts, &maker, m).await {
                            Ok((block, a, b)) => {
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
                            Err(e) => debug!(market = %m.id, "读取链上余额失败：{e:#}"),
                        }
                    }
                    match rest.erc20_balance(&usdt, &maker).await {
                        Ok(v) => {
                            let _ = ev_tx.send(Event::Collateral {
                                usdt: v as f64 / WEI as f64,
                            });
                        }
                        Err(e) => debug!("读取 USDT 余额失败：{e:#}"),
                    }
                }
            });
        }
        // JWT 续期（有效期 24 小时）
        if self.cfg.use_jwt {
            let rest = self.rest.clone();
            let mut tick = every(self.cfg.jwt_refresh_every);
            tokio::spawn(async move {
                tick.tick().await;
                loop {
                    tick.tick().await;
                    if let Err(e) = rest.authenticate().await {
                        error!("JWT 续期失败（稍后遇到 401 会再试）：{e:#}");
                    }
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
        let mut tick = tokio::time::interval(std::time::Duration::from_secs(1));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let send = |r: ExecReport| {
            let _ = ev_tx.send(Event::Exec(r));
        };
        loop {
            let (reports, actions): (Vec<ExecReport>, Vec<IoAction>) = tokio::select! {
                biased;
                Some(msg) = irx.recv() => {
                    let now = Utc::now();
                    match msg {
                        Internal::Placed { client_id, result } => self.state.on_placed(client_id, result, now),
                        Internal::Removed { client_ids, result } => self.state.on_removed(&client_ids, result, now),
                        Internal::OpenOrders(Ok(list)) => self.state.on_open_orders(&list, now),
                        Internal::OpenOrders(Err(e)) => {
                            debug!("拉取自己的挂单失败：{e}");
                            (vec![], vec![])
                        }
                        Internal::OrderStatus { client_id, result } => (self.state.on_order_status(client_id, result, now), vec![]),
                        Internal::Balances { market, block, a, b } => {
                            if let Some(reason) = self.state.on_balances(&market, block, a, b) {
                                error!(market = %market, "{reason}");
                                let _ = ev_tx.send(Event::Halt { market: Some(market), reason });
                            }
                            (vec![], vec![])
                        }
                    }
                }
                cmd = cmd_rx.recv() => {
                    let Some(cmd) = cmd else { break };
                    let now = Utc::now();
                    match cmd {
                        VenueCommand::Place { market, client_id, exec, price, size, expires_at, .. } => {
                            let built = match self.markets.get(&market) {
                                None => Err(anyhow!("该市场没有 predict 配置")),
                                Some(m) => self.build_order(m, exec, price, size, expires_at),
                            };
                            match built {
                                Err(e) => (vec![ExecReport::Rejected { market, client_id, reason: format!("build_order_failed: {e:#}") }], vec![]),
                                Ok(_) if !self.dry_run && self.rest.place_wait().is_some() => {
                                    // 限流额度快用完：把剩下的额度留给撤单
                                    (vec![ExecReport::Rejected { market, client_id, reason: "rate_limit_low: 限流额度不足，暂缓下单".into() }], vec![])
                                }
                                Ok((body, hash)) => {
                                    self.state.track(client_id, market.clone(), exec, price, hash.clone(), now);
                                    if self.dry_run {
                                        info!(market = %market, client_id, "[dry-run] 下单请求体（签名已打码）: {}", redact_body(&body));
                                        let _ = itx.send(Internal::Placed {
                                            client_id,
                                            result: Ok(CreateResult { order_id: hash.clone(), order_hash: hash }),
                                        });
                                    } else {
                                        let rest = self.rest.clone();
                                        let itx = itx.clone();
                                        let permits = place_permits.clone();
                                        tokio::spawn(async move {
                                            let _p = permits.acquire_owned().await;
                                            let result = rest.create_order(&body).await;
                                            let _ = itx.send(Internal::Placed { client_id, result });
                                        });
                                    }
                                    (vec![], vec![])
                                }
                            }
                        }
                        VenueCommand::Cancel { market, client_id } => self.state.on_cancel(client_id, &market),
                        VenueCommand::CancelAll { market } => (vec![], self.state.on_cancel_all(market.as_deref())),
                    }
                }
                _ = tick.tick() => (vec![], self.state.on_tick(Utc::now())),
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

/// 运维：撤掉当前钱包在这些 token 上的所有挂单（`prematch-mm cancel-all`）。
pub async fn cancel_all_open(rest: &PredictRest, tokens: &HashSet<String>) -> Result<RemoveResult> {
    let open = rest
        .open_orders()
        .await
        .map_err(|e| anyhow!("读取挂单失败：{e}"))?;
    let ids: Vec<String> = open
        .iter()
        .filter(|o| tokens.contains(&o.token_id))
        .map(|o| o.id.clone())
        .collect();
    let mut total = RemoveResult::default();
    for chunk in ids.chunks(REMOVE_BATCH) {
        let r = rest
            .remove_orders(chunk)
            .await
            .map_err(|e| anyhow!("撤单失败：{e}"))?;
        total.removed.extend(r.removed);
        total.noop.extend(r.noop);
        total.rejected.extend(r.rejected);
    }
    Ok(total)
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
        let b = parse_orderbook(&v, now);
        assert_eq!(b.best_bid().unwrap().price, 0.45);
        assert_eq!(b.best_ask().unwrap().size, 10.0);
        assert_eq!(b.updated_at.unwrap().timestamp_millis(), 1_700_000_000_123);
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

    #[test]
    fn place_timeout_is_unknown_not_rejected() {
        let mut s = st();
        s.track(1, "m".into(), Execution::BuyA, 0.47, "0xaa".into(), t0());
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
        let r = s.on_order_status(1, Ok(Some(vo("9", "0xaa", 0, "OPEN"))), t0());
        assert!(matches!(&r[0], ExecReport::Accepted { venue_id, .. } if venue_id == "9"));
        // 另一张：多次查询都不存在 → 才视为未下单
        s.track(2, "m".into(), Execution::BuyA, 0.47, "0xbb".into(), t0());
        s.on_placed(2, Err(RestError::Transport("timeout".into())), t0());
        for i in 0..3 {
            let r = s.on_order_status(2, Ok(None), t0() + Duration::seconds(i));
            if i < 2 {
                assert!(r.is_empty());
            } else {
                assert!(matches!(r[0], ExecReport::Rejected { .. }));
            }
        }
    }

    #[test]
    fn definite_rejection_frees_slot() {
        let mut s = st();
        s.track(1, "m".into(), Execution::BuyA, 0.47, "0xaa".into(), t0());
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
            s.track(cid, "m".into(), Execution::BuyA, 0.47, h.into(), t0());
            s.on_placed(
                cid,
                Ok(CreateResult {
                    order_id: format!("id{cid}"),
                    order_hash: h.into(),
                }),
                t0(),
            );
        }
        let acts = s.on_cancel_all(None);
        assert_eq!(acts.len(), 1);
        let rr = RemoveResult {
            removed: vec!["id1".into()],
            noop: vec!["id2".into()],
            rejected: vec!["id3".into()],
        };
        let (r, _) = s.on_removed(&[1, 2, 3], Ok(rr), t0());
        assert!(r.contains(&ExecReport::Cancelled {
            market: "m".into(),
            client_id: 1
        }));
        assert!(r.contains(&ExecReport::Cancelled {
            market: "m".into(),
            client_id: 2
        }));
        // HTTP 200 里的 rejected：仍在簿上，不能当成已撤
        assert!(
            r.iter()
                .any(|x| matches!(x, ExecReport::CancelRejected { client_id: 3, .. }))
        );
        assert_eq!(s.tracked[&3].state, TState::Open);
        // noop 的单立即按 hash 查最终成交量
        let acts = s.on_tick(t0());
        assert!(acts.contains(&IoAction::QueryHash {
            client_id: 2,
            hash: "0xbb".into()
        }));
    }

    #[test]
    fn batch_401_is_split() {
        let mut s = st();
        for (cid, h) in [(1, "0xaa"), (2, "0xbb")] {
            s.track(cid, "m".into(), Execution::BuyA, 0.47, h.into(), t0());
            s.on_placed(
                cid,
                Ok(CreateResult {
                    order_id: format!("id{cid}"),
                    order_hash: h.into(),
                }),
                t0(),
            );
        }
        s.on_cancel_all(None);
        let (_, acts) = s.on_removed(
            &[1, 2],
            Err(parse_error(401, r#"{"error":"unauthorized"}"#)),
            t0(),
        );
        assert_eq!(acts.len(), 2, "一个坏 id 会让整批 401：拆成单个重试");
    }

    #[test]
    fn fills_come_from_amount_filled_per_order() {
        let mut s = st();
        s.track(1, "m".into(), Execution::BuyA, 0.47, "0xaa".into(), t0());
        s.on_placed(
            1,
            Ok(CreateResult {
                order_id: "9".into(),
                order_hash: "0xaa".into(),
            }),
            t0(),
        );
        let (r, _) = s.on_open_orders(&[vo("9", "0xaa", 10 * WEI, "OPEN")], t0());
        assert!(
            matches!(&r[0], ExecReport::Fill { shares, fill_id, .. } if (*shares - 10.0).abs() < 1e-9 && fill_id == "0xaa:10000000000000000000")
        );
        // 同一快照再来一次：不重复
        let (r, _) = s.on_open_orders(&[vo("9", "0xaa", 10 * WEI, "OPEN")], t0());
        assert!(r.is_empty());
        // 先撤（removed），撤单前已撮合的 5 股稍后结算：观察期内按 hash 查到，仍计入原订单
        s.on_cancel(1, "m");
        s.on_removed(
            &[1],
            Ok(RemoveResult {
                removed: vec!["9".into()],
                ..Default::default()
            }),
            t0(),
        );
        let r = s.on_order_status(
            1,
            Ok(Some(vo("9", "0xaa", 15 * WEI, "CANCELLED"))),
            t0() + Duration::seconds(4),
        );
        assert!(
            matches!(&r[0], ExecReport::Fill { client_id: 1, shares, .. } if (*shares - 5.0).abs() < 1e-9)
        );
    }

    #[test]
    fn early_venue_cancel_is_reported_as_rejection() {
        let mut s = st();
        s.track(1, "m".into(), Execution::BuyA, 0.47, "0xaa".into(), t0());
        s.on_placed(
            1,
            Ok(CreateResult {
                order_id: "9".into(),
                order_hash: "0xaa".into(),
            }),
            t0(),
        );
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
        let r = s.on_order_status(
            1,
            Ok(Some(vo("9", "0xaa", 0, "CANCELLED"))),
            t0() + Duration::seconds(5),
        );
        assert!(
            matches!(&r[0], ExecReport::Rejected { reason, .. } if reason.starts_with("venue_cancelled"))
        );
    }

    #[test]
    fn orphans_are_cancelled() {
        let mut s = st();
        let (_, acts) = s.on_open_orders(
            &[
                vo("77", "0xzz", 0, "OPEN"),
                VenueOrder {
                    token_id: "999".into(), // 不是我们管理的 token
                    ..vo("78", "0xyy", 0, "OPEN")
                },
            ],
            t0(),
        );
        assert_eq!(
            acts,
            vec![IoAction::RemoveOrphans {
                ids: vec!["77".into()]
            }]
        );
    }

    #[test]
    fn balance_guard() {
        let mut s = st();
        s.set_baseline("m", 0, 0);
        s.track(1, "m".into(), Execution::BuyA, 0.47, "0xaa".into(), t0());
        s.on_placed(
            1,
            Ok(CreateResult {
                order_id: "9".into(),
                order_hash: "0xaa".into(),
            }),
            t0(),
        );
        s.on_open_orders(&[vo("9", "0xaa", 10 * WEI, "OPEN")], t0());
        // 链上与账本一致
        assert!(s.on_balances("m", 100, 10 * WEI, 0).is_none());
        // 节点落后（区块回退）：丢弃
        assert!(s.on_balances("m", 99, 0, 0).is_none());
        // 连续 3 次对不上（例如手动卖出了）→ 熔断，只报一次
        assert!(s.on_balances("m", 101, 4 * WEI, 0).is_none());
        assert!(s.on_balances("m", 102, 4 * WEI, 0).is_none());
        assert!(s.on_balances("m", 103, 4 * WEI, 0).is_some());
        assert!(s.on_balances("m", 104, 4 * WEI, 0).is_none());
    }

    #[test]
    fn cancel_before_ack_waits_for_ack() {
        let mut s = st();
        s.track(1, "m".into(), Execution::BuyA, 0.47, "0xaa".into(), t0());
        let (r, a) = s.on_cancel(1, "m");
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
}
