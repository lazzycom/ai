from types import SimpleNamespace as NS
import bot

CSV = """date,collection,floor_gram,floor_fixed_gram,lots_seen,auctions_seen
2026-11-03,plushpepe,7000,7000,1,0
2026-11-04,plushpepe,7500,,60,60
"""

def msg(text, reply=None):
    return NS(text=text, reply_to_message=NS(text=reply, caption=None) if reply else None)

assert bot.question_from(msg("ии сколько стоит BMW E34")) == "сколько стоит BMW E34"
assert bot.question_from(msg("ии", "какой флор?")) == "Вопрос собеседника: какой флор?"
assert bot.question_from(msg("иина пришла")) is None
assert "7500" in bot.find_floors("флор Plush Pepe", CSV) and "7000" not in bot.find_floors("plush pepe", CSV)
assert bot.find_floors("bmw e34", CSV) == ""
assert bot.parse_give("@Vasya_1 3") == ("vasya_1", 90)
assert bot.parse_give("vasya навсегда") == ("vasya", None)
assert bot.parse_give("@vasya 0") is None and bot.parse_give("@vasya") is None
print("OK")
