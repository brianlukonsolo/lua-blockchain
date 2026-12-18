package.path = "/app/?.lua;/app/?/init.lua;" .. package.path
package.cpath = "/usr/lib/x86_64-linux-gnu/lua/5.1/?.so;" .. package.cpath

local crypto = require("classes.crypto")
local hashing = require("classes.hashing")

local function assert_true(value, message)
    if not value then
        error(message or "assertion failed")
    end
end

local function shell_quote(value)
    return "'" .. tostring(value):gsub("'", "'\\''") .. "'"
end

local function write_file(path, content)
    local handle = assert(io.open(path, "wb"))
    handle:write(content)
    handle:close()
end

local function read_file(path)
    local handle = assert(io.open(path, "rb"))
    local content = handle:read("*a")
    handle:close()
    return content
end

local workdir = os.tmpname()
os.remove(workdir)
assert(os.execute("mkdir -p " .. shell_quote(workdir)))

local function openssl(arguments)
    local ok, _, code = os.execute("openssl " .. arguments .. " >/dev/null 2>&1")
    return ok == true and (code == nil or code == 0) or ok == 0
end

local message = '{"amount":1.5,"fee":0.01,"kind":"transfer","nonce":1}'

-- wallets use standard PEM formats
local wallet = assert(crypto.create_wallet())
assert_true(wallet.private_key:match("^%-%-%-%-%-BEGIN PRIVATE KEY%-%-%-%-%-\n") ~= nil, "private key should be PKCS#8 PEM")
assert_true(wallet.public_key:match("^%-%-%-%-%-BEGIN PUBLIC KEY%-%-%-%-%-\n") ~= nil, "public key should be SPKI PEM")
assert_true(wallet.address:match("^lbc_[0-9a-f]+$") ~= nil and #wallet.address == 44, "address should be lbc_ plus 40 hex characters")
assert_true(wallet.address == crypto.address_from_public_key(wallet.public_key), "address should come from the public key")
assert_true(crypto.create_wallet().address ~= wallet.address, "every wallet should be new")

write_file(workdir .. "/public.pem", wallet.public_key)
write_file(workdir .. "/private.pem", wallet.private_key)
write_file(workdir .. "/message", message)
assert_true(openssl("pkey -pubin -in " .. shell_quote(workdir .. "/public.pem") .. " -noout"), "openssl should read the public key")
assert_true(openssl("pkey -in " .. shell_quote(workdir .. "/private.pem") .. " -noout"), "openssl should read the private key")

-- sign and verify
local signature = assert(crypto.sign_message(wallet.private_key, message))
assert_true(crypto.verify_message(wallet.public_key, message, signature), "a fresh signature should verify")

-- signatures work both ways with the openssl command
write_file(workdir .. "/signature", hashing.decode_base64(signature))
assert_true(openssl("dgst -sha256 -verify " .. shell_quote(workdir .. "/public.pem") ..
    " -signature " .. shell_quote(workdir .. "/signature") .. " " .. shell_quote(workdir .. "/message")),
    "openssl should verify our signature")

assert_true(openssl("dgst -sha256 -sign " .. shell_quote(workdir .. "/private.pem") ..
    " -out " .. shell_quote(workdir .. "/cli_signature") .. " " .. shell_quote(workdir .. "/message")),
    "openssl should sign")
local cli_signature = hashing.encode_base64(read_file(workdir .. "/cli_signature"))
assert_true(crypto.verify_message(wallet.public_key, message, cli_signature), "we should verify an openssl signature")

-- browser (WebCrypto) signatures are raw 64-byte r||s, not DER
local der = hashing.decode_base64(signature)
local function read_integer(bytes, offset)
    local length = bytes:byte(offset + 1)
    local value = bytes:sub(offset + 2, offset + 1 + length):gsub("^%z+", "")
    return string.rep("\0", 32 - #value) .. value, offset + 2 + length
end
local r, next_offset = read_integer(der, 3)
local s = read_integer(der, next_offset)
assert_true(crypto.verify_message(wallet.public_key, message, hashing.encode_base64(r .. s)), "a raw r||s signature should verify")

-- rejections
assert_true(not crypto.verify_message(wallet.public_key, message .. " ", signature), "a changed message should fail")
assert_true(not crypto.verify_message(crypto.create_wallet().public_key, message, signature), "another key should fail")
assert_true(not crypto.verify_message(wallet.public_key, message, hashing.encode_base64("not a signature")), "garbage should fail")
assert_true(not crypto.verify_message(wallet.public_key, message, "@@@"), "invalid base64 should fail")
assert_true(not crypto.verify_message("-----BEGIN PUBLIC KEY-----\nAAAA\n-----END PUBLIC KEY-----", message, signature), "a broken public key should fail")
assert_true(crypto.sign_message("-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----", message) == nil, "a broken private key should fail")
assert_true(crypto.sign_message("not a key", message) == nil, "a non-PEM private key should fail")

-- a cached success must not let a different message through
assert_true(crypto.verify_message(wallet.public_key, message, signature), "repeat check should pass")
assert_true(not crypto.verify_message(wallet.public_key, message .. "x", signature), "cache must not leak to other messages")

-- transactions: the sender must own the key
local transaction = {
    amount = 1.5, fee = 0.01, kind = "transfer", nonce = 1, note = "",
    recipient = crypto.create_wallet().address, sender = wallet.address,
    timestamp = "2026-01-01T00:00:00Z", public_key = wallet.public_key
}
transaction.signature = assert(crypto.sign_message(wallet.private_key, crypto.build_signing_message(transaction)))
assert_true(crypto.verify_transaction_signature(transaction), "a signed transaction should verify")
local stolen = {}
for key, value in pairs(transaction) do stolen[key] = value end
stolen.sender = crypto.create_wallet().address
local ok, err = crypto.verify_transaction_signature(stolen)
assert_true(not ok and tostring(err):find("does not match", 1, true), "a sender that does not own the key should fail")

os.execute("rm -rf " .. shell_quote(workdir))
print("All crypto tests passed")
