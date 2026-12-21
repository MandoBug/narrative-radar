"""The brands and public figures we track, and how to spot them in a post."""

import re

NAMES = {
    "OpenAI": r"openai|chatgpt",
    "Anthropic": r"anthropic",
    "Elon Musk": r"elon|musk",
    "Tesla": r"teslas?",
    "SpaceX": r"spacex|starlink",
    "Disney": r"disney\w*",
}
PATTERNS = {
    name: re.compile(rf"\b({pattern})\b", re.IGNORECASE)
    for name, pattern in NAMES.items()
}

# A link like play.google.com/store is not someone talking about Google.
LINK = re.compile(r"https?://\S+|\S+\.\w+/\S*")


def find_names(text):
    text = LINK.sub(" ", text)
    return [name for name, pattern in PATTERNS.items() if pattern.search(text)]
