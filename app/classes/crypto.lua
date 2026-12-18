---
--- Wallet keys, signing and signature checks (ECDSA P-256 with SHA-256).
---
--- Everything runs in-process through OpenSSL (lua-luaossl): no child processes and
--- no temporary key files. Keys are PEM (PKCS#8 private, SPKI public) and signatures
--- are base64 DER, the same formats the earlier openssl-command version produced.
--- Raw 64-byte r||s signatures, as made by the browser's WebCrypto, are accepted too.
---
local canonical_json = require("classes.canonical_json")
local hashing = require("classes.hashing")
local pkey = require("openssl.pkey")
local digest = require("openssl.digest")
local cipher = require("openssl.cipher")
local kdf = require("openssl.kdf")
local rand = require("openssl.rand")

local crypto = {}

math.randomseed(os.time() + tonumber(tostring({}):match("0x(.*)"), 16))

-- Signature checks are pure functions of their inputs, so a result can be reused.
-- Every request replays the chain's transfers, so this turns repeat checks into a
-- table lookup. The cache is per process and bounded.
local VERIFIED_CACHE_LIMIT = 50000
local verified_cache = {}
local verified_cache_size = 0

local function trim(value)
    return tostring(value or ""):gsub("^%s+", ""):gsub("%s+$", "")
end

local function normalize_newlines(value)
    return tostring(value or ""):gsub("\r\n", "\n"):gsub("\r", "\n")
end

local function encode_base64(value)
    return hashing.encode_base64(value)
end

local function decode_base64(value)
    local normalized = trim(value):gsub("%s+", "")
    if normalized == "" then
        return nil
    end

    return hashing.decode_base64(normalized)
end

local function der_integer(value)
    local normalized = value
    while #normalized > 1 and normalized:byte(1) == 0 do
        normalized = normalized:sub(2)
    end

    if normalized:byte(1) >= 0x80 then
        normalized = string.char(0) .. normalized
    end

    return string.char(0x02, #normalized) .. normalized
end

local function raw_p256_signature_to_der(signature)
    if #signature ~= 64 then
        return signature
    end

    local r = der_integer(signature:sub(1, 32))
    local s = der_integer(signature:sub(33, 64))
    local sequence = r .. s

    return string.char(0x30, #sequence) .. sequence
end

local function sha256_digest(message)
    local context = digest.new("sha256")
    context:update(tostring(message or ""))
    return context
end

-- luaossl raises Lua errors on bad input; turn them into nil, message.
-- Like the openssl command this replaces, any key type OpenSSL can read is accepted,
-- so transfers already on existing chains keep validating.
local function load_key(pem, kind)
    local ok, key = pcall(pkey.new, pem, "PEM", kind)
    if not ok or not key then
        return nil, "Unable to read " .. kind .. " key"
    end

    return key
end

local function normalize_pem(value, label, required_header_patterns)
    local normalized = trim(normalize_newlines(value))
    if normalized == "" then
        return nil, string.lower(label) .. " is required"
    end

    local has_header = false
    for _, pattern in ipairs(required_header_patterns) do
        if normalized:match(pattern) then
            has_header = true
            break
        end
    end

    if not has_header then
        return nil, string.lower(label) .. " is invalid"
    end

    return normalized .. "\n"
end

function crypto.normalize_public_key_pem(public_key)
    return normalize_pem(public_key, "public key", {
        "^%-%-%-%-%-BEGIN PUBLIC KEY%-%-%-%-%-"
    })
end

function crypto.normalize_private_key_pem(private_key)
    return normalize_pem(private_key, "private key", {
        "^%-%-%-%-%-BEGIN PRIVATE KEY%-%-%-%-%-",
        "^%-%-%-%-%-BEGIN EC PRIVATE KEY%-%-%-%-%-"
    })
end

function crypto.normalize_signature(signature)
    local normalized = trim(signature):gsub("%s+", "")
    if normalized == "" then
        return nil, "signature is required"
    end

    return normalized
end

function crypto.normalize_address(address)
    local normalized = trim(address):lower()
    if normalized == "" then
        return nil, "address is required"
    end

    if not normalized:match("^lbc_[0-9a-f]+$") then
        return nil, "address is invalid"
    end

    return normalized
end

function crypto.address_from_public_key(public_key)
    local normalized, err = crypto.normalize_public_key_pem(public_key)
    if not normalized then
        return nil, err
    end

    return "lbc_" .. hashing.sha256(normalized):sub(1, 40)
end

function crypto.build_signing_payload(transaction)
    return {
        amount = tonumber(transaction.amount) or transaction.amount,
        fee = tonumber(transaction.fee) or 0,
        kind = "transfer",
        nonce = tonumber(transaction.nonce) or transaction.nonce,
        note = tostring(transaction.note or ""),
        recipient = tostring(transaction.recipient or ""),
        sender = tostring(transaction.sender or ""),
        timestamp = tostring(transaction.timestamp or "")
    }
end

function crypto.build_signing_message(transaction)
    return canonical_json.encode(crypto.build_signing_payload(transaction))
end

function crypto.create_wallet()
    local ok, key = pcall(pkey.new, { type = "EC", curve = "prime256v1" })
    if not ok or not key then
        return nil, "Unable to generate private key"
    end

    local normalized_private, private_err = crypto.normalize_private_key_pem(key:toPEM("private"))
    if not normalized_private then
        return nil, private_err
    end

    local normalized_public, public_key_err = crypto.normalize_public_key_pem(key:toPEM("public"))
    if not normalized_public then
        return nil, public_key_err
    end

    local address, address_err = crypto.address_from_public_key(normalized_public)
    if not address then
        return nil, address_err
    end

    return {
        private_key = normalized_private,
        public_key = normalized_public,
        address = address
    }
end

function crypto.sign_message(private_key, message)
    local normalized_private, private_err = crypto.normalize_private_key_pem(private_key)
    if not normalized_private then
        return nil, private_err
    end

    local key, key_err = load_key(normalized_private, "private")
    if not key then
        return nil, key_err
    end

    local ok, signature = pcall(key.sign, key, sha256_digest(message))
    if not ok or not signature then
        return nil, "Unable to sign message"
    end

    return encode_base64(signature)
end

local function verify_uncached(public_key, message, signature)
    local decoded_signature = decode_base64(signature)
    if not decoded_signature or decoded_signature == "" then
        return false, "signature is not valid base64"
    end

    local key, key_err = load_key(public_key, "public")
    if not key then
        return false, key_err
    end

    local ok, verified = pcall(key.verify, key, raw_p256_signature_to_der(decoded_signature), sha256_digest(message))
    if not ok or not verified then
        return false, "signature verification failed"
    end

    return true
end

function crypto.verify_message(public_key, message, signature)
    local normalized_public, public_err = crypto.normalize_public_key_pem(public_key)
    if not normalized_public then
        return false, public_err
    end

    local normalized_signature, signature_err = crypto.normalize_signature(signature)
    if not normalized_signature then
        return false, signature_err
    end

    message = tostring(message or "")
    local cache_key = hashing.sha256(table.concat({ normalized_public, normalized_signature, message }, "\0"))
    if verified_cache[cache_key] then
        return true
    end

    local verified, verify_err = verify_uncached(normalized_public, message, normalized_signature)
    if not verified then
        return false, verify_err
    end

    -- only successes are cached, so a failure is always re-checked
    if verified_cache_size >= VERIFIED_CACHE_LIMIT then
        verified_cache = {}
        verified_cache_size = 0
    end
    verified_cache[cache_key] = true
    verified_cache_size = verified_cache_size + 1

    return true
end

function crypto.verify_transaction_signature(transaction)
    local sender = crypto.normalize_address(transaction.sender)
    if not sender then
        return false, "sender address is invalid"
    end

    local derived_address, address_err = crypto.address_from_public_key(transaction.public_key)
    if not derived_address then
        return false, address_err
    end

    if sender ~= derived_address then
        return false, "sender address does not match the supplied public key"
    end

    return crypto.verify_message(transaction.public_key, crypto.build_signing_message(transaction), transaction.signature)
end

-- Backup encryption, byte-compatible with the openssl command, so a file can be
-- restored with:
--   openssl enc -d -aes-256-cbc -pbkdf2 -iter 600000 -md sha256 -in FILE.enc -out FILE -pass env:BLOCKCHAIN_BACKUP_ENCRYPTION_KEY
crypto.BACKUP_KDF_ITERATIONS = 600000
crypto.BACKUP_DECRYPT_COMMAND = "openssl enc -d -aes-256-cbc -pbkdf2 -iter " .. crypto.BACKUP_KDF_ITERATIONS ..
    " -md sha256 -in FILE.enc -out FILE -pass env:BLOCKCHAIN_BACKUP_ENCRYPTION_KEY"

local BACKUP_MAGIC = "Salted__"

local function derive_backup_key(passphrase, salt)
    local material = kdf.derive({
        type = "PBKDF2",
        md = "sha256",
        pass = passphrase,
        salt = salt,
        iter = crypto.BACKUP_KDF_ITERATIONS,
        outlen = 48
    })
    return material:sub(1, 32), material:sub(33, 48)
end

function crypto.encrypt_backup(plaintext, passphrase)
    if type(passphrase) ~= "string" or passphrase == "" then
        return nil, "backup encryption key is required"
    end

    local ok, result = pcall(function()
        local salt = rand.bytes(8)
        local key, iv = derive_backup_key(passphrase, salt)
        return BACKUP_MAGIC .. salt .. cipher.new("aes-256-cbc"):encrypt(key, iv):final(tostring(plaintext or ""))
    end)
    if not ok or not result then
        return nil, "Unable to encrypt backup file"
    end

    return result
end

function crypto.decrypt_backup(data, passphrase)
    data = tostring(data or "")
    if data:sub(1, #BACKUP_MAGIC) ~= BACKUP_MAGIC or #data < 32 then
        return nil, "not an encrypted backup file"
    end

    local ok, result = pcall(function()
        local key, iv = derive_backup_key(passphrase, data:sub(9, 16))
        return cipher.new("aes-256-cbc"):decrypt(key, iv):final(data:sub(17))
    end)
    if not ok or not result then
        return nil, "Unable to decrypt backup file (wrong key?)"
    end

    return result
end

return crypto
