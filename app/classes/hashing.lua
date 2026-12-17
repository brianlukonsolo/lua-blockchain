---
--- SHA-256 and base64 helpers, backed by OpenSSL (lua-luaossl) and LuaSocket's mime module.
--- They work everywhere this project runs Lua: the nginx workers, the P2P and gossip
--- daemons, and the plain LuaJIT tests.
---
local digest = require("openssl.digest")
local mime = require("mime")

local hashing = {}

-- SHA-256 of a string, as 64 lowercase hex characters
function hashing.sha256(value)
    local bytes = digest.new("sha256"):final(tostring(value))
    return (("%02x"):rep(#bytes):format(bytes:byte(1, -1)))
end

function hashing.encode_base64(value)
    value = tostring(value or "")
    if value == "" then
        return ""
    end
    return (mime.b64(value))
end

-- Whitespace is ignored. Returns nil when the input contains anything other than
-- base64 characters, so malformed input is rejected instead of being skipped over.
function hashing.decode_base64(value)
    local normalized = tostring(value or ""):gsub("%s+", "")
    if normalized:find("[^A-Za-z0-9+/=]") then
        return nil
    end
    return mime.unb64(normalized) or ""
end

return hashing
