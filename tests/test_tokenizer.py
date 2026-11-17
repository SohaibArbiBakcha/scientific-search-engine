from src.common.tokenizer import tokenize


def test_basic():
    assert tokenize("Scaling Language Models with LoRA!") == ["scaling", "language", "models", "lora"]

def test_hyphen_and_numbers():
    assert tokenize("fine-tuning GPT-4 on 2023 data") == ["fine", "tuning", "gpt", "2023", "data"]

def test_empty():
    assert tokenize(None) == [] and tokenize("") == [] and tokenize("  ... ") == []

def test_unicode_normalisation():
    assert tokenize("ＢＥＲＴ model") == ["bert", "model"]
