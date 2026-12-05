//! Predict.fun 下单通道（实盘）。
//!
//! **已核对**（来自官方 SDK 源码：npm `@predictdotfun/sdk` 1.3.8、PyPI `predict-sdk` 0.0.22）：
//! - EIP-712 域：name = "predict.fun CTF Exchange"，version = "1"，chainId 56/97，
//!   verifyingContract 按 neg_risk × yield_bearing 选 4 个交易所合约之一
//! - Order 结构（字段顺序与类型）、Side（BUY=0 / SELL=1）、SignatureType（EOA=0）
//! - 金额：价格截断到 3 位有效数字、数量 5 位有效数字，精度 1e18；
//!   BUY：makerAmount = price×qty/1e18，takerAmount = qty；SELL：makerAmount = qty，takerAmount = price×qty/1e18
//! - 下单请求体：`{ data: { order: { ...签名订单, hash }, pricePerShare, strategy: "LIMIT" } }`
//! - 合约地址、限价单支持 expiration（秒级时间戳）
//!
//! **未核对**（本环境访问不到 dev.predict.fun）：REST 路径、鉴权流程、响应字段、撤单接口。
//! 这些全部做成配置项，live 模式要求 `predict.endpoints_verified = true`。
//!
//! 成交检测不依赖未知的订单接口：直接读链上 ERC-1155 余额（ConditionalTokens.balanceOf），
//! 按余额变化归因到我们的挂单（每侧最多一张单，所以归因是唯一的）。
//! 运行期间不要在同一账户手动交易这些市场，否则会被误认为成交。

use super::{ExecReport, VenueCommand};
use crate::config::{BookOutcome, MarketConfig, PredictConfig};
use crate::engine::Event;
use crate::pricing::book::L2Book;
use crate::risk::Execution;
use crate::types::MarketId;
use anyhow::{Context, Result, anyhow, bail};
use chrono::{DateTime, Utc};
use k256::ecdsa::{RecoveryId, Signature, SigningKey, VerifyingKey};
use serde_json::{Value, json};
use sha3::{Digest, Keccak256};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::{Semaphore, mpsc};
use tracing::{debug, error, info, warn};

pub const WEI: u128 = 1_000_000_000_000_000_000;
pub const PROTOCOL_NAME: &str = "predict.fun CTF Exchange";
pub const PROTOCOL_VERSION: &str = "1";
const ORDER_TYPE: &str = "Order(uint256 salt,address maker,address signer,address taker,uint256 tokenId,uint256 makerAmount,uint256 takerAmount,uint256 expiration,uint256 nonce,uint256 feeRateBps,uint8 side,uint8 signatureType)";
const DOMAIN_TYPE: &str =
    "EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)";
/// SDK：数量低于 1e16 wei（0.01 股）会被拒。
pub const MIN_QTY_WEI: u128 = 10_000_000_000_000_000;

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
        let bytes = hex::decode(h).context("私钥不是十六进制")?;
        let key = SigningKey::from_slice(&bytes).map_err(|_| anyhow!("私钥非法"))?;
        let address = address_of(key.verifying_key());
        Ok(Self { key, address })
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
    let notional = price.checked_mul(qty).ok_or_else(|| anyhow!("金额溢出"))? / WEI;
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

/// 签名并生成下单请求体。
pub fn signed_order_body(
    wallet: &Wallet,
    chain_id: u64,
    verifying_contract: &Address,
    o: &OrderData,
    price_per_share: u128,
) -> Result<(Value, String)> {
    let digest = order_digest(chain_id, verifying_contract, o)?;
    let sig = wallet.sign_digest(&digest)?;
    let hash = format!("0x{}", hex::encode(digest));
    let body = json!({
        "data": {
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
        }
    });
    Ok((body, hash))
}

static SALT_COUNTER: AtomicU64 = AtomicU64::new(0);

/// SDK 的 salt 是 [0, 2^31] 的随机数；这里用时间 + 计数器，保证同进程内不重复。
pub fn new_salt() -> u64 {
    let nanos = Utc::now().timestamp_subsec_nanos() as u64;
    let n = SALT_COUNTER.fetch_add(1, Ordering::Relaxed);
    (nanos
        .wrapping_mul(2_654_435_761)
        .wrapping_add(n.wrapping_mul(40_503)))
        % 2_147_483_648
}

// ───────────────────────── 链上余额（成交检测）─────────────────────────

/// ERC-1155 `balanceOf(address,uint256)` 的 calldata。
pub fn balance_of_calldata(owner: &Address, token_id: &str) -> Result<String> {
    let selector = &keccak(b"balanceOf(address,uint256)")[..4];
    let mut data = selector.to_vec();
    data.extend_from_slice(&addr_word(owner));
    data.extend_from_slice(&u256_from_dec(token_id)?);
    Ok(format!("0x{}", hex::encode(data)))
}

/// 解析 eth_call 返回的 uint256（只取低 128 位，余额不会超过）。
pub fn parse_u256_hex_as_u128(s: &str) -> Result<u128> {
    let h = s.trim().strip_prefix("0x").unwrap_or(s.trim());
    if h.is_empty() {
        return Ok(0);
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

// ───────────────────────── REST 客户端（路径可配置，未核对）─────────────────────────

pub struct PredictRest {
    http: reqwest::Client,
    cfg: PredictConfig,
    api_key: Option<String>,
    jwt: tokio::sync::RwLock<Option<String>>,
}

/// 在响应 JSON 里按顺序找第一个存在的字段（响应格式未核对，做容错）。
fn first_str(v: &Value, paths: &[&str]) -> Option<String> {
    paths.iter().find_map(|p| {
        let x = v.pointer(p)?;
        match x {
            Value::String(s) => Some(s.clone()),
            Value::Number(n) => Some(n.to_string()),
            _ => None,
        }
    })
}

fn num(v: &Value) -> Option<f64> {
    match v {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.parse().ok(),
        _ => None,
    }
}

/// 解析订单簿 levels：支持 [[price, qty], ...] 或 [{price, size|quantity}, ...]。
pub fn parse_levels(v: Option<&Value>) -> Vec<(f64, f64)> {
    let Some(Value::Array(items)) = v else {
        return vec![];
    };
    items
        .iter()
        .filter_map(|it| match it {
            Value::Array(pair) if pair.len() >= 2 => Some((num(&pair[0])?, num(&pair[1])?)),
            Value::Object(_) => Some((
                num(it.get("price")?)?,
                num(it
                    .get("size")
                    .or_else(|| it.get("quantity"))
                    .or_else(|| it.get("qty"))?)?,
            )),
            _ => None,
        })
        .collect()
}

pub fn parse_orderbook(v: &Value, now: DateTime<Utc>) -> L2Book {
    let root = v.get("data").unwrap_or(v);
    let mut book = L2Book::new();
    book.replace(
        parse_levels(root.get("bids")),
        parse_levels(root.get("asks")),
        now,
    );
    book
}

impl PredictRest {
    pub fn new(cfg: PredictConfig) -> Result<Self> {
        let api_key = std::env::var(&cfg.api_key_env)
            .ok()
            .filter(|s| !s.is_empty());
        Ok(Self {
            http: reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(10))
                .build()?,
            cfg,
            api_key,
            jwt: tokio::sync::RwLock::new(None),
        })
    }

    fn url(&self, path: &str) -> String {
        format!("{}{}", self.cfg.base_url.trim_end_matches('/'), path)
    }

    async fn request(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<&Value>,
    ) -> Result<Value> {
        let mut req = self.http.request(method, self.url(path));
        if let Some(k) = &self.api_key {
            req = req.header(self.cfg.api_key_header.as_str(), k);
        }
        if let Some(jwt) = self.jwt.read().await.as_ref() {
            req = req.bearer_auth(jwt);
        }
        if let Some(b) = body {
            req = req.json(b);
        }
        let resp = req.send().await.with_context(|| format!("请求 {path}"))?;
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            bail!(
                "{path} 返回 {status}: {}",
                text.chars().take(500).collect::<String>()
            );
        }
        Ok(serde_json::from_str(&text).unwrap_or(Value::String(text)))
    }

    /// 登录换 JWT：取待签名消息 → personal_sign → 提交。
    pub async fn authenticate(&self, wallet: &Wallet) -> Result<()> {
        let msg = self
            .request(reqwest::Method::GET, &self.cfg.auth_message_path, None)
            .await?;
        let message = first_str(&msg, &["/data/message", "/message"])
            .ok_or_else(|| anyhow!("登录消息响应里没有 message 字段: {msg}"))?;
        let sig = wallet.personal_sign(&message)?;
        let body = json!({
            "signer": address_hex(&wallet.address),
            "message": message,
            "signature": format!("0x{}", hex::encode(sig)),
        });
        let resp = self
            .request(reqwest::Method::POST, &self.cfg.auth_path, Some(&body))
            .await?;
        let token = first_str(&resp, &["/data/token", "/token", "/data/jwt"])
            .ok_or_else(|| anyhow!("登录响应里没有 token 字段: {resp}"))?;
        *self.jwt.write().await = Some(token);
        Ok(())
    }

    pub async fn orderbook(&self, market_id: &str, now: DateTime<Utc>) -> Result<L2Book> {
        let path = self.cfg.orderbook_path.replace("{market_id}", market_id);
        let v = self.request(reqwest::Method::GET, &path, None).await?;
        Ok(parse_orderbook(&v, now))
    }

    /// 下单，返回交易所订单 id（找不到时用订单 hash）。
    pub async fn create_order(&self, body: &Value, hash: &str) -> Result<String> {
        let v = self
            .request(
                reqwest::Method::POST,
                &self.cfg.create_order_path,
                Some(body),
            )
            .await?;
        Ok(first_str(
            &v,
            &[
                "/data/orderId",
                "/data/id",
                "/data/order/id",
                "/orderId",
                "/id",
            ],
        )
        .unwrap_or_else(|| hash.to_string()))
    }

    pub async fn cancel_orders(&self, ids: &[String]) -> Result<()> {
        let body = json!({ "data": { "ids": ids } });
        self.request(
            reqwest::Method::POST,
            &self.cfg.cancel_orders_path,
            Some(&body),
        )
        .await?;
        Ok(())
    }

    pub async fn erc1155_balance(
        &self,
        contract: &str,
        owner: &Address,
        token_id: &str,
    ) -> Result<u128> {
        let body = json!({
            "jsonrpc": "2.0", "id": 1, "method": "eth_call",
            "params": [{ "to": contract, "data": balance_of_calldata(owner, token_id)? }, "latest"]
        });
        let v: Value = self
            .http
            .post(&self.cfg.rpc_url)
            .json(&body)
            .send()
            .await?
            .json()
            .await?;
        if let Some(err) = v.get("error") {
            bail!("eth_call 出错: {err}");
        }
        parse_u256_hex_as_u128(v.get("result").and_then(Value::as_str).unwrap_or("0x0"))
    }
}

// ───────────────────────── 执行器 ─────────────────────────

#[derive(Debug, Clone)]
pub struct PredictMarket {
    pub id: MarketId,
    pub market_id: String,
    pub token_a: String,
    pub token_b: String,
    pub neg_risk: bool,
    pub yield_bearing: bool,
    pub fee_rate_bps: u32,
    pub book_outcome: BookOutcome,
    pub tick: f64,
}

impl PredictMarket {
    pub fn from_config(m: &MarketConfig, tick: f64) -> Option<Self> {
        let p = m.predict.as_ref()?;
        Some(Self {
            id: m.id.clone(),
            market_id: p.market_id.clone(),
            token_a: p.token_a.clone(),
            token_b: p.token_b.clone(),
            neg_risk: p.neg_risk,
            yield_bearing: p.yield_bearing,
            fee_rate_bps: p.fee_rate_bps,
            book_outcome: p.book_outcome,
            tick,
        })
    }
}

#[derive(Debug, Clone)]
struct LiveOrder {
    market: MarketId,
    exec: Execution,
    quote_price: f64,
    venue_id: Option<String>,
    cancel_requested: bool,
}

enum Internal {
    Placed {
        client_id: u64,
        result: Result<String>,
    },
    Cancelled {
        client_ids: Vec<u64>,
        result: Result<()>,
    },
    Balances {
        market: MarketId,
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
    markets: HashMap<MarketId, PredictMarket>,
    dry_run: bool,
}

impl PredictExecutor {
    pub fn new(cfg: &PredictConfig, markets: Vec<PredictMarket>, dry_run: bool) -> Result<Self> {
        let key = std::env::var(&cfg.private_key_env)
            .with_context(|| format!("环境变量 {} 未设置（私钥）", cfg.private_key_env))?;
        let wallet = Wallet::from_hex(&key)?;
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
        Ok(Self {
            rest: Arc::new(PredictRest::new(cfg.clone())?),
            wallet: Arc::new(wallet),
            maker,
            chain_id: cfg.chain_id,
            contracts,
            markets: markets.into_iter().map(|m| (m.id.clone(), m)).collect(),
            dry_run,
        })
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
        let amounts = limit_amounts(exec.is_buy(), price_wei, shares_to_wei(size))?;
        if amounts.price_per_share != price_wei {
            bail!("价格 {token_price} 超过 3 位有效数字，会被截断，拒绝下单");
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
            nonce: 0,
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
        )
    }

    /// 主循环：处理引擎命令和异步回执。盘口轮询、链上余额读取都在独立任务里，
    /// 网络慢不会卡住撤单。
    pub async fn run(
        self,
        mut cmd_rx: mpsc::UnboundedReceiver<VenueCommand>,
        ev_tx: mpsc::UnboundedSender<Event>,
        cfg: PredictConfig,
    ) {
        if !self.dry_run
            && cfg.use_jwt
            && let Err(e) = self.rest.authenticate(&self.wallet).await
        {
            error!("Predict 登录失败：{e:#}。不会下单。");
            return;
        }
        let (itx, mut irx) = mpsc::unbounded_channel::<Internal>();
        let permits = Arc::new(Semaphore::new(4));
        let mut orders: HashMap<u64, LiveOrder> = HashMap::new();
        // 最近撤掉的订单（链上结算有延迟，撤单后仍可能出现它的成交）；有界，从新到旧查找
        let mut closed: std::collections::VecDeque<(u64, LiveOrder)> =
            std::collections::VecDeque::new();
        let mut balances: HashMap<MarketId, (u128, u128)> = HashMap::new();

        // 盘口轮询（直接把事件发给引擎）
        if cfg.endpoints_verified {
            let rest = self.rest.clone();
            let markets: Vec<PredictMarket> = self.markets.values().cloned().collect();
            let ev_tx = ev_tx.clone();
            let every = cfg
                .book_poll_every
                .to_std()
                .unwrap_or_default()
                .max(std::time::Duration::from_millis(500));
            tokio::spawn(async move {
                let mut tick = tokio::time::interval(every);
                loop {
                    tick.tick().await;
                    for m in &markets {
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
                            Err(e) => debug!(market = %m.id, "拉取 Predict 盘口失败: {e:#}"),
                        }
                    }
                }
            });
        }
        // 链上余额轮询（结果回到本循环做成交归因）
        if !self.dry_run {
            let rest = self.rest.clone();
            let markets: Vec<PredictMarket> = self.markets.values().cloned().collect();
            let itx = itx.clone();
            let maker = self.maker;
            let contracts = self.contracts;
            let every = cfg
                .balance_poll_every
                .to_std()
                .unwrap_or_default()
                .max(std::time::Duration::from_millis(500));
            tokio::spawn(async move {
                let mut tick = tokio::time::interval(every);
                loop {
                    tick.tick().await;
                    for m in &markets {
                        let ct = contracts.conditional_tokens(m.neg_risk, m.yield_bearing);
                        let a = rest.erc1155_balance(ct, &maker, &m.token_a).await;
                        let b = rest.erc1155_balance(ct, &maker, &m.token_b).await;
                        match (a, b) {
                            (Ok(a), Ok(b)) => {
                                if itx
                                    .send(Internal::Balances {
                                        market: m.id.clone(),
                                        a,
                                        b,
                                    })
                                    .is_err()
                                {
                                    return;
                                }
                            }
                            _ => warn!(market = %m.id, "读取链上余额失败"),
                        }
                    }
                }
            });
        }

        let send = |r: ExecReport| {
            let _ = ev_tx.send(Event::Exec(r));
        };
        loop {
            tokio::select! {
                biased;
                Some(msg) = irx.recv() => match msg {
                    Internal::Placed { client_id, result } => {
                        let Some(o) = orders.get_mut(&client_id) else { continue };
                        match result {
                            Ok(venue_id) => {
                                o.venue_id = Some(venue_id.clone());
                                send(ExecReport::Accepted { market: o.market.clone(), client_id, venue_id: venue_id.clone() });
                                if o.cancel_requested {
                                    self.spawn_cancel(&itx, &permits, vec![client_id], vec![venue_id]);
                                }
                            }
                            Err(e) => {
                                let o = orders.remove(&client_id).expect("存在");
                                send(ExecReport::Rejected { market: o.market, client_id, reason: format!("{e:#}") });
                            }
                        }
                    }
                    Internal::Cancelled { client_ids, result } => {
                        for client_id in client_ids {
                            let Some(o) = orders.get(&client_id).cloned() else { continue };
                            match &result {
                                Ok(()) => {
                                    orders.remove(&client_id);
                                    closed.push_back((client_id, o.clone()));
                                    if closed.len() > 64 {
                                        closed.pop_front();
                                    }
                                    send(ExecReport::Cancelled { market: o.market, client_id });
                                }
                                Err(e) => send(ExecReport::CancelRejected { market: o.market, client_id, reason: format!("{e:#}") }),
                            }
                        }
                    }
                    Internal::Balances { market, a, b } => {
                        let Some(m) = self.markets.get(&market) else { continue };
                        let Some((pa, pb)) = balances.insert(market.clone(), (a, b)) else { continue };
                        for (exec, delta) in attribute_balance_change(pa, pb, a, b) {
                            let shares = delta as f64 / WEI as f64;
                            // 先找在簿订单，再找最近撤掉的（从新到旧）
                            let found = orders
                                .iter()
                                .find(|(_, o)| o.market == market && o.exec == exec)
                                .map(|(id, o)| (*id, o.quote_price))
                                .or_else(|| {
                                    closed
                                        .iter()
                                        .rev()
                                        .find(|(_, o)| o.market == market && o.exec == exec)
                                        .map(|(id, o)| (*id, o.quote_price))
                                });
                            match found {
                                Some((client_id, price)) => {
                                    // 手续费按 Polymarket 式公式估算：费率 × min(p, 1−p) × 股数（以交易所实际扣费为准）
                                    let fee = (m.fee_rate_bps as f64 / 10_000.0) * price.min(1.0 - price) * shares;
                                    send(ExecReport::Fill { market: market.clone(), client_id, price, shares, fee, ts: Utc::now() });
                                }
                                None => warn!(market = %market, ?exec, shares, "链上余额变化找不到对应挂单（是否有手动交易？）"),
                            }
                        }
                    }
                },
                cmd = cmd_rx.recv() => {
                    let Some(cmd) = cmd else { break };
                    match cmd {
                        VenueCommand::Place { market, client_id, exec, price, size, expires_at, .. } => {
                            let Some(m) = self.markets.get(&market) else {
                                send(ExecReport::Rejected { market, client_id, reason: "该市场没有 predict 配置".into() });
                                continue;
                            };
                            match self.build_order(m, exec, price, size, expires_at) {
                                Err(e) => send(ExecReport::Rejected { market, client_id, reason: format!("{e:#}") }),
                                Ok((body, hash)) => {
                                    orders.insert(client_id, LiveOrder { market: market.clone(), exec, quote_price: price, venue_id: None, cancel_requested: false });
                                    if self.dry_run {
                                        info!(market = %market, client_id, "[dry-run] 下单请求体: {body}");
                                        let _ = itx.send(Internal::Placed { client_id, result: Ok(hash) });
                                    } else {
                                        let rest = self.rest.clone();
                                        let itx = itx.clone();
                                        let permits = permits.clone();
                                        tokio::spawn(async move {
                                            let _p = permits.acquire_owned().await;
                                            let result = rest.create_order(&body, &hash).await;
                                            let _ = itx.send(Internal::Placed { client_id, result });
                                        });
                                    }
                                }
                            }
                        }
                        VenueCommand::Cancel { market, client_id } => match orders.get_mut(&client_id) {
                            None => send(ExecReport::CancelRejected { market, client_id, reason: "not found".into() }),
                            Some(o) => match o.venue_id.clone() {
                                None => o.cancel_requested = true, // 下单回执到达后立即撤
                                Some(id) => self.spawn_cancel(&itx, &permits, vec![client_id], vec![id]),
                            },
                        },
                        VenueCommand::CancelAll { market } => {
                            let mut ids = Vec::new();
                            let mut venue_ids = Vec::new();
                            for (cid, o) in orders.iter_mut() {
                                if market.as_ref().is_some_and(|m| *m != o.market) {
                                    continue;
                                }
                                match &o.venue_id {
                                    Some(v) => {
                                        ids.push(*cid);
                                        venue_ids.push(v.clone());
                                    }
                                    None => o.cancel_requested = true,
                                }
                            }
                            if !ids.is_empty() {
                                self.spawn_cancel(&itx, &permits, ids, venue_ids);
                            }
                        }
                    }
                }
            }
        }
    }

    fn spawn_cancel(
        &self,
        itx: &mpsc::UnboundedSender<Internal>,
        permits: &Arc<Semaphore>,
        client_ids: Vec<u64>,
        venue_ids: Vec<String>,
    ) {
        if self.dry_run {
            info!(?venue_ids, "[dry-run] 撤单");
            let _ = itx.send(Internal::Cancelled {
                client_ids,
                result: Ok(()),
            });
            return;
        }
        let rest = self.rest.clone();
        let itx = itx.clone();
        let permits = permits.clone();
        tokio::spawn(async move {
            let _p = permits.acquire_owned().await;
            let result = rest.cancel_orders(&venue_ids).await;
            let _ = itx.send(Internal::Cancelled { client_ids, result });
        });
    }
}

/// 余额变化 → (执行方式, 数量 wei)。A 增加 = BuyA 成交，A 减少 = SellA，B 同理。
pub fn attribute_balance_change(
    prev_a: u128,
    prev_b: u128,
    a: u128,
    b: u128,
) -> Vec<(Execution, u128)> {
    let mut out = Vec::new();
    if a > prev_a {
        out.push((Execution::BuyA, a - prev_a));
    } else if a < prev_a {
        out.push((Execution::SellA, prev_a - a));
    }
    if b > prev_b {
        out.push((Execution::BuyB, b - prev_b));
    } else if b < prev_b {
        out.push((Execution::SellB, prev_b - b));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    const TEST_KEY: &str = "0x4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318";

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
        // 0.001 tick 的价格也不会被截断
        assert_eq!(price_to_wei(0.535, 0.001).unwrap(), 535_000_000_000_000_000);
        assert_eq!(shares_to_wei(12.345), 1234 * (WEI / 100));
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
            signed_order_body(&w, 56, &exchange, &order, 470_000_000_000_000_000).unwrap();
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
        // EIP-191 登录签名
        assert_eq!(
            hex::encode(w.personal_sign("predict login").unwrap()),
            "abdc10184569ec919c21c86ccabe2542d931203122f1a202b79f27a9e88419cc6a3fbb6cba41b7d93c5a626b6f1294e5f63e21f59c5b73d2fee9014bde6d24fd1b"
        );
    }

    #[test]
    fn balance_of_selector() {
        let owner = parse_address("0x2c7536E3605D9C16a7a3D7b1898e529396a65c23").unwrap();
        let data = balance_of_calldata(&owner, "1").unwrap();
        assert!(data.starts_with("0x00fdd58e"));
        assert_eq!(data.len(), 2 + 8 + 128);
        assert_eq!(
            parse_u256_hex_as_u128(
                "0x0000000000000000000000000000000000000000000000000de0b6b3a7640000"
            )
            .unwrap(),
            WEI
        );
        assert_eq!(parse_u256_hex_as_u128("0x").unwrap(), 0);
    }

    #[test]
    fn attribution() {
        assert_eq!(
            attribute_balance_change(0, 0, 5, 0),
            vec![(Execution::BuyA, 5)]
        );
        assert_eq!(
            attribute_balance_change(10, 3, 4, 7),
            vec![(Execution::SellA, 6), (Execution::BuyB, 4)]
        );
        assert!(attribute_balance_change(1, 1, 1, 1).is_empty());
    }

    #[test]
    fn orderbook_parsing_is_tolerant() {
        let now = Utc::now();
        let v: Value = serde_json::from_str(r#"{"success":true,"data":{"bids":[[0.45,100],[0.44,"20"]],"asks":[{"price":"0.55","size":10}]}}"#).unwrap();
        let b = parse_orderbook(&v, now);
        assert_eq!(b.best_bid().unwrap().price, 0.45);
        assert_eq!(b.best_ask().unwrap().size, 10.0);
    }
}
