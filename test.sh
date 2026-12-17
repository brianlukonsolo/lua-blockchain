docker compose run --rm lua_blockchain sh -lc '
set -eu
luajit /tests/hashing_spec.lua
luajit /tests/blockchain_spec.lua
luajit /tests/config_spec.lua
'
