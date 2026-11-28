import json
import pytest
import tranfi


def test_authoring_preserves_stages():
    source = 'csv | sort -x | head 2 | csv'
    plan = tranfi.parse_dsl(source)
    assert [s['op'] for s in json.loads(plan)['steps']] == [
        'codec.csv.decode', 'sort', 'head', 'codec.csv.encode']
    text = tranfi.format_dsl(plan)
    assert json.loads(tranfi.parse_dsl(text)) == json.loads(plan)
    assert [s['op'] for s in json.loads(tranfi.compile_dsl(source))['steps']] == [
        'codec.csv.decode', 'top', 'codec.csv.encode']


@pytest.mark.parametrize('plan', [
    {'steps': [{'op': 'head', 'args': {'n': 2, 'unknown': True}}]},
    {'steps': [{'op': 'head', 'args': {'n': 2}, 'enabled': False}]},
    {'steps': [{'op': 'filter', 'args': {'expr': 'x == "a|b"'}}]},
])
def test_format_refuses_loss(plan):
    with pytest.raises(ValueError, match='lossless'):
        tranfi.format_dsl(plan)
