from sentiment_function import sentiment

phrases = [
    "I love this, it is great!",
    "This is terrible, I hate it",
    "I am at the office",
    "",
]

for p in phrases:
    print(repr(p), "->", sentiment(p))