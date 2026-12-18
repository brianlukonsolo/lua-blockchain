package.path = "/app/?.lua;/app/?/init.lua;" .. package.path
package.cpath = "/usr/lib/x86_64-linux-gnu/lua/5.1/?.so;" .. package.cpath

local Blockchain = require("classes.blockchain")
local crypto = require("classes.crypto")

local function assert_true(value, message)
    if not value then
        error(message or "assertion failed")
    end
end

local function shell_quote(value)
    return "'" .. tostring(value):gsub("'", "'\\''") .. "'"
end

local function read_file(path)
    local handle = io.open(path, "rb")
    if not handle then
        return nil
    end
    local content = handle:read("*a")
    handle:close()
    return content
end

local function write_file(path, content)
    local handle = assert(io.open(path, "wb"))
    handle:write(content)
    handle:close()
end

local function list_files(directory)
    local files = {}
    local pipe = assert(io.popen("ls -1 " .. shell_quote(directory)))
    for name in pipe:lines() do
        files[#files + 1] = name
    end
    pipe:close()
    return files
end

local workdir = os.tmpname()
os.remove(workdir)
assert(os.execute("mkdir -p " .. shell_quote(workdir .. "/keys")))

local identity = assert(crypto.create_wallet())
local tls_key = assert(crypto.create_wallet())
local paths = {
    identity_private = workdir .. "/keys/node_identity_private.pem",
    identity_public = workdir .. "/keys/node_identity_public.pem",
    tls_key = workdir .. "/keys/node_p2p_key.pem",
    tls_cert = workdir .. "/keys/node_p2p_cert.pem"
}
write_file(paths.identity_private, identity.private_key)
write_file(paths.identity_public, identity.public_key)
write_file(paths.tls_key, tls_key.private_key)
write_file(paths.tls_cert, "-----BEGIN CERTIFICATE-----\nnot-secret\n-----END CERTIFICATE-----\n")

local blockchain = Blockchain.new({
    file_name = workdir .. "/blockchain.db",
    difficulty_prefix = "00",
    node_identity_private_key_path = paths.identity_private,
    node_identity_public_key_path = paths.identity_public,
    p2p_tls_key_path = paths.tls_key,
    p2p_tls_cert_path = paths.tls_cert
})

local function no_plaintext_private_keys(directory)
    for _, name in ipairs(list_files(directory)) do
        local content = read_file(directory .. "/" .. name) or ""
        assert_true(not content:find("PRIVATE KEY", 1, true), name .. " must not contain a plaintext private key")
    end
end

-- 1. without an encryption key, private keys are left out
local plain_dir = workdir .. "/backups-plain"
local manifest = assert(blockchain:create_backup({ backup_dir = plain_dir, label = "plain" }))
assert_true(manifest.private_keys.encrypted == false, "manifest should say keys are not encrypted")
assert_true(#manifest.private_keys.skipped == 2, "both private keys should be skipped")
assert_true(manifest.files.database ~= nil, "the database is always backed up")
assert_true(manifest.files["node-identity-public.pem"] ~= nil, "public key is still backed up")
assert_true(manifest.files["p2p-tls-cert.pem"] ~= nil, "certificate is still backed up")
assert_true(manifest.files["node-identity-private.pem"] == nil, "private key must not be copied")
no_plaintext_private_keys(plain_dir)

-- 2. with an encryption key, private keys are written encrypted
local key = "a-long-backup-passphrase-for-tests-0123456789"
local encrypted_dir = workdir .. "/backups-encrypted"
manifest = assert(blockchain:create_backup({ backup_dir = encrypted_dir, label = "enc", encryption_key = key }))
assert_true(manifest.private_keys.encrypted == true, "manifest should say keys are encrypted")
assert_true(manifest.private_keys.decrypt_with:find("openssl enc -d", 1, true) ~= nil, "manifest should say how to decrypt")
local identity_file = manifest.files["node-identity-private.pem.enc"]
local tls_file = manifest.files["p2p-tls-key.pem.enc"]
assert_true(identity_file and tls_file, "both encrypted key files should be listed")
no_plaintext_private_keys(encrypted_dir)

-- 3. they decrypt back to the original keys, with our code and with the openssl command
assert_true(crypto.decrypt_backup(read_file(identity_file), key) == identity.private_key, "identity key should round-trip")
assert_true(crypto.decrypt_backup(read_file(tls_file), key) == tls_key.private_key, "TLS key should round-trip")
assert_true(crypto.decrypt_backup(read_file(identity_file), key .. "x") == nil, "a wrong key must not decrypt")
assert_true(crypto.decrypt_backup("not encrypted", key) == nil, "a plain file is not accepted")

local decrypted_path = workdir .. "/decrypted.pem"
local command = crypto.BACKUP_DECRYPT_COMMAND
    :gsub("FILE%.enc", shell_quote(identity_file))
    :gsub("%-out FILE", "-out " .. shell_quote(decrypted_path))
local ok = os.execute("BLOCKCHAIN_BACKUP_ENCRYPTION_KEY=" .. shell_quote(key) .. " " .. command .. " 2>/dev/null")
assert_true(ok == true or ok == 0, "the documented openssl command should decrypt the backup")
assert_true(read_file(decrypted_path) == identity.private_key, "openssl should recover the original key")

-- 4. two backups of the same key differ (random salt)
local again = assert(blockchain:create_backup({ backup_dir = encrypted_dir, label = "enc2", encryption_key = key }))
assert_true(read_file(again.files["node-identity-private.pem.enc"]) ~= read_file(identity_file), "each backup should use a fresh salt")

os.execute("rm -rf " .. shell_quote(workdir))
print("All backup tests passed")
