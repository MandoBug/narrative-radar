from names import find_names


def test_finds_every_name_in_a_post():
    assert find_names("Elon Musk is ruining Tesla") == ["Elon Musk", "Tesla"]


def test_ignores_names_inside_links():
    assert find_names("new shoes https://shop.com/tesla-style openai.com/blog") == []


def test_ignores_names_inside_other_words():
    assert find_names("the musketeers visited Muskegon") == []
