import os, tempfile
os.chdir(tempfile.mkdtemp())
import bot
w = ["capcut", "spoti", "chatgpt"]
assert bot.matches("lf capcut", w) == ["capcut"]
assert bot.matches("Lf spoti 1m lp, can proc now", w) == ["spoti"]
assert bot.matches("WTB ChatGPT plus", w) == ["chatgpt"]
assert bot.matches("selling capcut", w) == []
assert bot.matches("half price capcut", w) == []
bot.q("INSERT INTO licenses(key,plan) VALUES('K','trial')")
assert bot.activate(1, "K") == "trial" and bot.activate(2, "K") is None
assert bot.active_user(1) and not bot.active_user(2)
print("all tests passed")
assert bot.parse_group("@MyGroup") == ("public", "mygroup")
assert bot.parse_group("https://t.me/buysell_ph") == ("public", "buysell_ph")
assert bot.parse_group("t.me/+AbC-123_x") == ("invite", "AbC-123_x")
assert bot.parse_group("https://t.me/joinchat/AbC123") == ("invite", "AbC123")
assert bot.parse_group("hello") is None
bot.q("INSERT INTO ignored VALUES(?,?) ON CONFLICT DO NOTHING", 1, 2)
print("group tests passed")
