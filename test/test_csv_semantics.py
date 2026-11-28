"""Native binding coverage for literal and strict typed CSV boundaries."""
import json
import pytest
import tranfi as tf


def run(text, *steps):
    return [json.loads(row) for row in tf.pipeline(list(steps)).run(input=text.encode()).output_text.splitlines()]


def test_literal_csv_headers():
    rows = run('001,x\n002,1\n', tf.codec.csv(header=False, infer=False), tf.codec.jsonl_encode())
    assert list(rows[0].values()) == ['001', 'x']
    assert list(rows[1].values()) == ['002', '1']


def test_late_conflict_rejects():
    text = 'x\n' + '\n'.join(str(i) for i in range(1099)) + '\ncategory\n'
    with pytest.raises(Exception, match='type conflict.*column.*x'):
        run(text, tf.codec.csv(type_errors='error'), tf.codec.jsonl_encode())


def test_safe_integer_wire_format():
    rows = run('id,x\n9007199254740993,1\n', tf.codec.csv(), tf.codec.jsonl_encode(safe_integers=True))
    assert rows == [{'id': '9007199254740993', 'x': 1}]


@pytest.mark.parametrize("token", [b"\xe9", b"\xc0\xaf", b"\xed\xa0\x80", b"\xf4\x90\x80\x80", b"\0"])
@pytest.mark.parametrize("header", [False, True])
def test_csv_rejects_malformed_text(token, header):
    data = (b"x,caf" + token + b"\n1,ok\n" if header else
            b"x,label\n1,caf" + token + b"\n")
    reason = "NUL" if token == b"\0" else "UTF-8"
    location = "header column 2" if header else "data row 1, column 2"
    with pytest.raises(Exception, match=reason + ".*" + location):
        tf.pipeline([tf.codec.csv(), tf.codec.jsonl_encode()]).run(input=data)


def test_csv_unicode_categories_remain_distinct():
    assert run('label\ncafé\ncafè\n日本\n😀\n', tf.codec.csv(),
               tf.codec.jsonl_encode()) == [
        {"label": value} for value in ["café", "cafè", "日本", "😀"]]


def test_collecting_inference_keeps_empty_and_numeric_batches():
    rows = run('x,y\n,1\n,2\n2.5,3\n4,4.5\n',
               tf.codec.csv(batch_size=2, infer_batches=True, safe_integers=True),
               tf.codec.jsonl_encode())
    assert rows == [{"x": None, "y": 1}, {"x": None, "y": 2},
                    {"x": 2.5, "y": 3}, {"x": 4, "y": 4.5}]
    with pytest.raises(Exception, match='unsafe integer'):
        run('x\n9007199254740993\n2.5\n',
            tf.codec.csv(infer_batches=True, safe_integers=True),
            tf.codec.jsonl_encode())
