wrk.method = "POST"
wrk.headers["Content-Type"] = "application/json"

wrk.body = [[
[
  {
    "Instrument":  "H100",
    "locality":    "Anywhere",
    "relTo":       "",
    "side":        "BUY",
    "type":        "LIMIT",
    "timeInForce": "GTC",
    "amount":      1,
    "price":       3.0
  }
]
]]
