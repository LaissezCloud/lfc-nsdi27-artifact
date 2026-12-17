wrk.method = "POST"
wrk.headers["Content-Type"] = "application/json"

-- Upper bound from env, default 100000
local max_n = tonumber(os.getenv("WRK_MAX_N") or "100000")

-- Per-thread seeding to avoid identical streams
function setup(thread)
  thread:set("seed", os.time() + thread:id() * 101)
  thread:set("max_n", max_n)
end

function init(args)
  local s = wrk.thread:get("seed")
  max_n   = wrk.thread:get("max_n")
  math.randomseed(s)
end

local function build_body()
  local id = math.random(1, max_n)
  local instrument = string.format("H100_%06d", id)
  return string.format([[
[
  {
    "Instrument":  "%s",
    "locality":    "",
    "relTo":       "",
    "side":        "SELL",
    "type":        "LIMIT",
    "timeInForce": "GTC",
    "amount":      1,
    "price":       2.0
  }
]
]], instrument)
end

request = function()
  return wrk.format(nil, nil, nil, build_body())
end
