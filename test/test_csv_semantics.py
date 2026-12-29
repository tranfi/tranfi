"""Native binding coverage for literal and strict typed CSV boundaries."""
import json
import math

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


def test_csv_numeric_type_survives_short_file_boundary(tmp_path):
    a, b = tmp_path / 'a.csv', tmp_path / 'b.csv'
    a.write_bytes(b'price\n1\n2')
    b.write_bytes(b'price\n12.5\n5\n')
    files = [a, b]
    p = tf.pipeline('csv skip_repeated_header=true | stats count,sum | csv')
    assert p.run(input_files=files, chunk_size=2).output == b'column,count,sum\nprice,4,20.5\n'
    with pytest.raises(RuntimeError, match=r'type conflict.*row 3, column 1 \(price\)'):
        tf.pipeline('csv | csv').run(input_files=files)
    b.write_bytes(b'price\nN/A\n5\n')
    with pytest.raises(RuntimeError, match=r'type conflict.*row 3, column 1 \(price\)'):
        p.run(input_files=files, chunk_size=2)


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


@pytest.mark.parametrize('third', ['-0', '-0.0', '1.25'])
@pytest.mark.parametrize('first,second', [
    ('9007199254740992', '9007199254740993'),
    ('-9007199254740992', '-9007199254740993'),
    ('9223372036854775806', '9223372036854775807'),
    ('-9223372036854775808', '-9223372036854775807'),
])
def test_csv_integer_identity_and_decimal_rounding(first, second, third):
    for ordered in ([first, second, third], [third, first, second]):
        text = 'id,other\n' + ''.join(f'"{token}",1.5\n' for token in ordered)
        literal = [{'id': token, 'other': '1.5'} for token in ordered]
        assert run(text, tf.codec.csv(infer=False), tf.codec.jsonl_encode()) == literal
        for batch in (3, 1024):
            for chunk in (1, 128):
                for strict in ('false', 'true'):
                    plan = (f'csv batch_size={batch} safe_integers={strict} type_errors=error'
                            ' | jsonl safe_integers=true')
                    int_first = ordered[0] == first
                    if (int_first and third == '1.25') or (not int_first and third != '-0' and strict == 'true'):
                        with pytest.raises(RuntimeError, match='unsafe integer'):
                            tf.pipeline(plan).run(input=text.encode(), chunk_size=chunk)
                        continue
                    result = tf.pipeline(plan).run(input=text.encode(), chunk_size=chunk)
                    actual = [json.loads(row)['id'] for row in result.output.splitlines()]
                    if int_first or third == '-0':
                        assert actual == [0 if v == third else v for v in ordered]
                    else:
                        assert actual == list(map(float, ordered))


@pytest.mark.parametrize('type_errors', ['null', 'error'])
def test_strict_float_rejects_late_unsafe_integer(type_errors):
    for batch in (1, 2):
        with pytest.raises(RuntimeError, match=r'unsafe integer.*row 3, column 2 \(id\)'):
            run('k,id\n0,0.5\n1,42\n2,9007199254740993\n',
                tf.codec.csv(batch_size=batch, type_errors=type_errors, safe_integers=True),
                tf.codec.csv_encode())


@pytest.mark.parametrize('zero', ['-0', '-0.0', '-0e0'])
@pytest.mark.parametrize('type_errors', ['null', 'error'])
def test_frozen_int_accepts_zero_and_preserves_ids(zero, type_errors):
    text = 'id\n9007199254740992\n9007199254740993\n' + zero + '\n'
    for batch in (1, 2):
        rows = run(text, tf.codec.csv(batch_size=batch, type_errors=type_errors),
                   tf.codec.jsonl_encode(safe_integers=True))
        assert [row['id'] for row in rows] == ['9007199254740992', '9007199254740993', 0]
        literal = run(text, tf.codec.csv(batch_size=batch, infer=False), tf.codec.jsonl_encode())
        assert [row['id'] for row in literal] == ['9007199254740992', '9007199254740993', zero]


@pytest.mark.parametrize('exact', [2**53, 10**16 + 2, -(2**63), 2**63 - 1024])
def test_csv_exact_promotion_and_safe_range(exact):
    for batch in (1, 2):
        text = f'x\n1.5\n{exact}\n'
        result = run(text, tf.codec.csv(batch_size=batch), tf.codec.jsonl_encode())
        assert result == [{'x': 1.5}, {'x': exact}]
        with pytest.raises(RuntimeError, match='unsafe integer'):
            run(text, tf.codec.csv(batch_size=batch, safe_integers=True), tf.codec.jsonl_encode())


@pytest.mark.parametrize('size', [7, 8, 9, 64, 129])
@pytest.mark.parametrize('quoted', [False, True])
def test_csv_span_boundaries(size, quoted):
    value = 'a' * size
    field = f'"{value}"' if quoted else value
    text = f'x\n{field}\n'
    end = tf.codec.jsonl_encode()
    assert run(text, tf.codec.csv(max_record_bytes=len(field)), end) == [{'x': value}]
    with pytest.raises(Exception, match='exceeds max_record_bytes'):
        run(text, tf.codec.csv(max_record_bytes=len(field) - 1), end)
    for invalid, reason in [(b'\0', 'NUL'), (b'\xff', 'UTF-8')]:
        with pytest.raises(Exception, match=reason):
            tf.pipeline([tf.codec.csv(), end]).run(
                input=text.encode().replace(b'a' * size, b'a' * size + invalid))


def test_csv_integer_endpoints_and_escaped_spans():
    text = 'id,s\n-9223372036854775808,"left,""""x""end"\n9223372036854775807,"a,b"\n'
    assert tf.pipeline([tf.codec.csv(), tf.codec.csv_encode()]).run(
        input=text.encode()).output_text == text


@pytest.mark.parametrize('row', [1024, 1025, 2001])
@pytest.mark.parametrize('zero', ['-0', '-0.0', '-0e0'])
def test_csv_zero_does_not_drop_an_observation(row, zero):
    text = ('x\n' + '1\n' * (row - 1) + zero + '\n3\n').encode()
    for chunk in (7, 65536):
        result = tf.pipeline('csv | stats count,sum | jsonl').run(input=text, chunk_size=chunk)
        assert json.loads(result.output) == {'column': 'x', 'count': row + 1, 'sum': row + 2}


@pytest.mark.parametrize('wide', ['1152921504606847000', '-1152921504606847000',
                                  '123456789012345678901', '123456789012345680000',
                                  '100000000000000000000', '-123456789012345678901'])
@pytest.mark.parametrize('position', [0, 500, 1023, 1024, 2000])
def test_csv_decimal_outlier_is_numeric(wide, position):
    # Compare operations with numeric references. Text round trips alone hid an
    # inferred string column that produced an empty filter and blank statistics.
    tokens = [f'{i}.5' for i in range(500)] + ['1.5'] * 1500
    tokens.insert(position, wide)
    data = ('x\n' + '\n'.join(tokens) + '\n').encode()
    decoder = 'csv'
    if position == 0 and int(wide) != float(wide):
        with pytest.raises(RuntimeError, match='unsafe integer.*row 1'):
            tf.pipeline('csv | stats count | jsonl').run(input=data)
        decoder = 'csv infer=false | cast x=float64 on_error=fail'
    values = list(map(float, tokens))
    result = tf.pipeline(decoder + ' | filter "col(x) > 495" | jsonl').run(input=data, chunk_size=31)
    assert [json.loads(line)['x'] for line in result.output.splitlines()] == [
        x for x in values if x > 495]
    result = tf.pipeline(decoder + ' | stats count,avg,min,max | jsonl').run(input=data)
    profile = json.loads(result.output)
    assert profile['count'] == len(values)
    assert profile['avg'] == pytest.approx(math.fsum(values) / len(values), rel=1e-15)
    assert (profile['min'], profile['max']) == (min(values), max(values))
    with pytest.raises(RuntimeError, match=rf'unsafe integer.*row {position + 1}, column 1'):
        run(data.decode(), tf.codec.csv(safe_integers=True), tf.codec.jsonl_encode())


def test_csv_wide_integer_only_identifiers_are_literal():
    ids = ['123456789012345678901', '123456789012345678902', '-0']
    text = 'x\n' + '\n'.join(ids) + '\n'
    assert run(text, tf.codec.csv(), tf.codec.jsonl_encode()) == [{'x': v} for v in ids]


@pytest.mark.parametrize('token', ['N/A', '18446744073709551615', 'bad', '1.2e+', '1e999'])
def test_csv_conflict_is_not_missing_by_default(token):
    text = 'k,x\n' + '0,1\n' * 2000 + '1,' + token + '\n'
    for decoder in (tf.codec.csv, tf.codec.csv_decode):
        with pytest.raises(RuntimeError, match=r'type conflict.*row 2001, column 2 \(x\)'):
            run(text, decoder(), tf.codec.jsonl_encode())
        assert run(text, decoder(type_errors='null'), tf.codec.jsonl_encode())[-1]['x'] is None


@pytest.mark.parametrize('digits', [63, 64, 81, 308, 309, 310])
def test_csv_long_numeric_fields_keep_numeric_semantics(digits):
    token = '1' + '0' * (digits - 1)
    for batch in (1, 2):
        decoder = tf.codec.csv(batch_size=batch)
        text = f'x\n1.5\n{token}\n'
        if digits <= 309:
            assert run(text, decoder, tf.codec.jsonl_encode())[-1]['x'] == float(token)
        else:
            with pytest.raises(RuntimeError, match='type conflict.*row 2, column 1'):
                run(text, decoder, tf.codec.jsonl_encode())
        assert run(f'x\n{token}\n', decoder, tf.codec.jsonl_encode()) == [{'x': token}]


@pytest.mark.parametrize('token', ['1e309', '-1e-999', '9' * 309],
                         ids=['overflow', 'underflow', 'integer-overflow'])
def test_csv_out_of_range_number_does_not_turn_other_decimals_into_text(token):
    for batch in (1, 2):
        text = f'x\n1.5\n{token}\n'
        with pytest.raises(RuntimeError, match='type conflict.*row 2, column 1'):
            run(text, tf.codec.csv(batch_size=batch), tf.codec.jsonl_encode())
        assert run(text, tf.codec.csv(batch_size=batch, type_errors='null'),
                   tf.codec.jsonl_encode()) == [{'x': 1.5}, {'x': None}]


def test_explicit_numeric_csv_handles_subnormal_values():
    # strtod may set ERANGE for a nonzero, representable subnormal.
    data = b'g,x\na,5e-324\na,5e-324\n'
    for operation, expected in [
        ('cast x=float64 on_error=fail', data),
        ('group-agg g sum:x:total', b'g,total\na,1e-323\n'),
        ('pivot g x sum', b'a\n1e-323\n'),
    ]:
        result = tf.pipeline(f'csv infer=false | {operation} | csv').run(
            input=data, allow_blocking=True)
        assert result.output == expected
    for invalid in [b'1e309', b'-1e-999']:
        with pytest.raises(RuntimeError, match='float_out_of_range'):
            tf.pipeline('csv infer=false | cast x=float64 on_error=fail | csv').run(
                input=b'x\n' + invalid + b'\n')


@pytest.mark.parametrize('size', [1, 2, 1024])
@pytest.mark.parametrize('op', ['stats count,avg | csv', 'filter "col(x)>0" | csv'])
def test_frozen_wide_integer_column_rejects_late_decimal(size, op):
    data = b'x\n123456789012345678901\n' + b'1\n' * (size - 1) + b'1.5\n'
    # Earlier text batches cannot be reinterpreted when the first decimal arrives.
    with pytest.raises(RuntimeError, match=rf'type conflict.*row {size + 1}, column 1'):
        tf.pipeline(f'csv batch_size={size} | {op}').run(input=data)
    raw = tf.pipeline(f'csv batch_size={size} infer=false | csv').run(input=data)
    assert raw.output == data
    cast = tf.pipeline(f'csv batch_size={size} infer=false | cast x=float64 on_error=fail | {op}')
    result = cast.run(input=data).output.splitlines()
    if op.startswith('filter'):
        assert len(result) == size + 2
    else:
        expected = (float('123456789012345678901') + size + 0.5) / (size + 1)
        assert float(result[1].split(b',')[2]) == pytest.approx(expected, rel=1e-15)


@pytest.mark.parametrize('op', [
    'stats count,avg', 'group-agg g sum:price:s', 'filter "col(price) < 13" | stats count',
    'sort price', 'derive d=col(price)*2', 'normalize price method=minmax',
    'rolling-sum price 3 r', 'tail 3', 'filter "col(price) > 0"', 'unique price | stats count',
])
def test_csv_late_price_matches_jsonl(op):
    prices = [10 + i % 90 for i in range(1500)] + [12.5, 20, 7.25] + [10] * 1100
    data = 'g,price\n' + ''.join(f'{"ab"[i % 2]},{v}\n' for i, v in enumerate(prices))
    records = ''.join(f'{{"g":"{"ab"[i % 2]}","price":{v}}}\n' for i, v in enumerate(prices))
    suffix = f' | {op} | csv'
    expected = tf.pipeline('jsonl' + suffix).run(input=records.encode(), allow_blocking=True)
    actual = tf.pipeline('csv strict=true type_errors=error' + suffix).run(
        input=data.encode(), chunk_size=53, allow_blocking=True)
    assert actual.output == expected.output


@pytest.mark.parametrize('size', [1, 3, 1024])
@pytest.mark.parametrize('boundary', ['batch_size', 'max_batch_bytes'])
def test_csv_price_widens_once_with_nulls(size, boundary):
    data = b'x\n1\n2\n3\n\n-4\n"1.25e1"\n5\n\n' + b'1\n' * 1025
    plan = f'csv {boundary}={size} type_errors=null safe_integers=true | jsonl'
    for chunk in (1, 197):
        result = tf.pipeline(plan).run(input=data, chunk_size=chunk)
        assert [json.loads(row)['x'] for row in result.output.splitlines()] == [
            1, 2, 3, None, -4, 12.5, 5, None] + [1] * 1025


@pytest.mark.parametrize('at', [0, 1023, 1200, 1499])
def test_csv_safe_integers_checks_earlier_batches(at):
    tokens = ['1'] * 1500 + ['12.5']
    tokens[at] = '1152921504606847000'
    text = 'p\n' + '\n'.join(tokens) + '\n'
    for batch in (1, 1024, 2000):
        with pytest.raises(RuntimeError, match=rf'unsafe integer.*row {at + 1}, column 1'):
            run(text, tf.codec.csv(batch_size=batch, safe_integers=True), tf.codec.csv_encode())
        with pytest.raises(RuntimeError, match=rf'unsafe integer.*row {at + 1}, column 1'):
            run(text, tf.codec.csv(batch_size=batch), tf.codec.jsonl_encode())


@pytest.mark.parametrize('position', [1, 1023, 1024, 1500, 2999])
@pytest.mark.parametrize('type_errors', ['error', 'null'])
def test_unique_never_collapses_integer_prefix(position, type_errors):
    ids = [str(1152921504606847001 + i) for i in range(3000)]
    ids.insert(position, '12e5')
    data = ('id\n' + '\n'.join(ids) + '\n').encode()
    op = ' | unique id | stats count | jsonl'
    for resample in ('false', 'true'):
        plan = f'csv type_errors={type_errors} infer_batches={resample}' + op
        with pytest.raises(RuntimeError, match=r'unsafe integer.*row 1, column 1 \(id\)'):
            tf.pipeline(plan).run(input=data, allow_blocking=True)
    raw = tf.pipeline('csv infer=false' + op).run(input=data, allow_blocking=True)
    assert json.loads(raw.output)['count'] == len(ids)


def test_quoted_empty_string_is_evidence_for_text():
    data = 'x,y\n"",1\n2,\n3,""\n'
    rows = run(data, tf.codec.csv(quoted_nulls=False), tf.codec.jsonl_encode())
    assert rows == [{'x': '', 'y': '1'}, {'x': '2', 'y': None}, {'x': '3', 'y': ''}]


@pytest.mark.parametrize('batch', [1, 1024])
@pytest.mark.parametrize('drop,header', [('', ''), (' --drop', ' header=false')])
def test_onehot_csv_rejects_late_categories(batch, drop, header):
    data = ('city\n' + 'NY\n' * batch + 'LA\n').encode()
    for chunk in (1, 65536):
        plan = f'csv batch_size={batch} | onehot city{drop} | csv{header}'
        with pytest.raises(RuntimeError, match='csv.*columns changed'):
            tf.pipeline(plan).run(input=data, chunk_size=chunk)
    plan = f'csv batch_size={batch} | onehot city categories=NY unknown=other --drop | csv'
    rows = tf.pipeline(plan).run(input=data).output_text.splitlines()
    assert rows == ['city_NY,city___other__'] + ['1,0'] * batch + ['0,1']
    # Named outputs can grow, and selecting a fixed set still yields valid CSV.
    prefix = f'csv batch_size={batch} | onehot city | '
    rows = tf.pipeline(prefix + 'jsonl').run(input=data).output.splitlines()
    assert json.loads(rows[-1]) == {'city': 'LA', 'city_NY': 0, 'city_LA': 1}
    assert tf.pipeline(prefix + 'select city_NY | csv').run(input=data).output_text == (
        'city_NY\n' + '1\n' * batch + '0\n')


@pytest.mark.parametrize('integer', [2**53, -(2**63), 2**63 - 1024, 10**20, -(2**100), 2**1023])
def test_exact_integer_prefix_can_widen(integer):
    data = f'x\n5\n{integer}\n2.5\n'.encode()
    for batch in ([1, 2, 1024] if -(2**63) <= integer < 2**63 else [1024]):
        plan = f'csv batch_size={batch} | sort x | jsonl'
        rows = tf.pipeline(plan).run(input=data, allow_blocking=True).output.splitlines()
        assert [json.loads(row)['x'] for row in rows] == sorted([5, integer, 2.5])
        with pytest.raises(RuntimeError, match='unsafe integer.*row 2'):
            tf.pipeline(plan.replace('csv ', 'csv safe_integers=true ')).run(
                input=data, allow_blocking=True)


@pytest.mark.parametrize('integer', [2**53, 2**60, 10**20, 2**100])
def test_exact_prefix_cannot_mask_later_integer_collision(integer):
    for middle in ([integer + 1, '2.5'], ['2.5', integer + 1]):
        data = f'x\n{integer}\n{middle[0]}\n{middle[1]}\n'.encode()
        for opt in (['', ' infer_batches=true batch_size=1'] if integer < 2**63 else ['']):
            row = 2 + middle.index(integer + 1)
            with pytest.raises(RuntimeError, match=f'unsafe integer.*row {row}'):
                tf.pipeline(f'csv{opt} | unique x | csv').run(input=data, allow_blocking=True)
