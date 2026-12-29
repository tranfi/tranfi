"""Python binding parity tests for prepared numeric transforms."""

from array import array
import ctypes
import importlib
from fractions import Fraction
from itertools import permutations
import json
import math
import os
from pathlib import Path
import struct
import sys
import threading
import time

import pytest


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'py'))
if (ROOT / 'build' / 'libtranfi.so').exists():
    os.environ.setdefault('TRANFI_LIB_PATH', str(ROOT / 'build' / 'libtranfi.so'))

import tranfi
from tranfi import _ffi


VECTORS = json.loads(
    (ROOT / 'test' / 'vectors' / 'prepared_transform_v1.json').read_text())
SCHEMA64 = [{'id': 'x0', 'name': 'x0', 'dtype': 'float64'}]
SCHEMA32 = [{'id': 'x0', 'name': 'x0', 'dtype': 'float32'}]


def test_utf8_categories_roundtrip():
    schema = [{'id': 'x0', 'dtype': 'utf8'}]
    table = {'rows': 5, 'columns': [{
        'data': ['South', 'North', 'South', 'é', None], 'validity': b'\x0f'}]}
    with tranfi.TransformRecipe.from_json(
            recipe_text('categorical_mode_onehot_all_zero')) as recipe:
        with recipe.analyzer(schema) as analyzer:
            analyzer.push(table)
            with analyzer.finalize() as plan:
                blob = plan.to_bytes()
    with tranfi.TransformPlan.from_bytes(blob) as restored:
        with restored.apply(schema) as apply:
            result = apply.run({'rows': 5, 'columns': [{
                'data': ['North', 'South', None, 'unseen', 'é'], 'validity': b'\x1b'}]})
            assert result.rows == 5 and result.columns == 3
            assert list(result.data) == [1, 0, 0, 0, 1, 0, 0, 1, 0, 0, 0, 0, 0, 0, 1]
        assert [field['category'] for field in json.loads(restored.schema_json())] == [
            {'t': 'str', 'v': 'North'}, {'t': 'str', 'v': 'South'}, {'t': 'str', 'v': 'é'}]


@pytest.mark.parametrize('text', ['a\x00b', '\ud800', '\udfff'])
def test_utf8_cell_errors_have_stable_code(text):
    schema = [{'id': 'x0', 'dtype': 'utf8'}]
    with tranfi.TransformRecipe.from_json(
            recipe_text('categorical_mode_onehot_all_zero')) as recipe:
        with recipe.analyzer(schema) as analyzer:
            with pytest.raises(tranfi.TranfiTransformError) as caught:
                analyzer.push({'rows': 1, 'columns': [{'data': [text]}]})
            assert caught.value.code == 100


SUPPORTED_CASES = [
    case for case in VECTORS['semanticCases']
    if case['recipe'] in {
        'categorical_mode_label_other', 'categorical_mode_label_sentinel',
        'categorical_mode_onehot_all_zero',
        'categorical_mode_onehot_other',
        'categorical_mode_zero_onehot_all_zero',
        'categorical_mode_zero_label_other',
        'categorical_mode_none', 'categorical_mode_zero_none',
        'categorical_none_label_error', 'categorical_none_label_other',
        'categorical_none_label_sentinel', 'categorical_none_none',
        'categorical_none_onehot_all_zero',
        'categorical_none_onehot_error', 'categorical_none_onehot_other',
        'infer_two_categories', 'infer_two_categories_median',
        'infer_two_categories_none',
        'infer_two_categories_onehot_all_zero',
        'numeric_mean_standard', 'numeric_median_none',
        'numeric_median_zero_none',
        'numeric_none_none', 'numeric_zero_minmax'
    } and 'expectedError' not in case
]


def recipe_text(name):
    return json.dumps(VECTORS['recipes'][name], separators=(',', ':'))


def double_from_bits(value):
    if value is None:
        return float('nan')
    return struct.unpack('>d', bytes.fromhex(value))[0]


def double_bits(value):
    return struct.pack('>d', value).hex()


def float32_from_bits(value):
    return struct.unpack('=f', struct.pack('=I', value))[0]


def make_table(values, dtype='d', validity=None):
    column = {'data': array(dtype, values)}
    if validity is not None:
        column['validity'] = validity
    return {'rows': len(values), 'columns': [column]}


def large_cancellation_fixture():
    identifier = 'x' + 'a' * (4 * 1024 * 1024)
    recipe = json.loads(recipe_text('numeric_none_none'))
    recipe['columns'][0]['sourceId'] = identifier
    return (
        json.dumps(recipe, separators=(',', ':')),
        [{'id': identifier, 'name': 'large feature', 'dtype': 'float64'}],
        tranfi.TransformLimits(
            max_recipe_bytes=8 * 1024 * 1024,
            max_string_bytes=8 * 1024 * 1024),
    )


def assert_in_call_cancelled(token, action, *, after_polls=1):
    baseline = token._poll_count
    ready = threading.Event()
    observed = []

    def request_after_entry():
        ready.set()
        deadline = time.monotonic() + 5
        while (token._poll_count < baseline + after_polls
               and time.monotonic() < deadline):
            time.sleep(0)
        if token._poll_count >= baseline + after_polls:
            observed.append(token._poll_count)
            token.request()

    canceller = threading.Thread(target=request_after_entry)
    canceller.start()
    assert ready.wait(timeout=5)
    started = time.monotonic()
    try:
        with pytest.raises(tranfi.TranfiTransformError) as caught:
            action()
    finally:
        canceller.join(timeout=5)
    assert not canceller.is_alive()
    assert observed
    assert token.requested
    assert token._poll_count >= baseline + after_polls
    assert time.monotonic() - started < 5
    assert caught.value.code == 109


def test_ctypes_layout_and_safe_limits():
    assert ctypes.sizeof(_ffi._TfTransformLimitsV1) == 184
    assert ctypes.sizeof(_ffi._TfTransformRuntimeV1) == 64
    assert ctypes.sizeof(_ffi._TfFieldViewV1) == 48
    assert ctypes.sizeof(_ffi._TfSchemaViewV1) == 32
    assert ctypes.sizeof(_ffi._TfColumnViewV1) == 64
    assert ctypes.sizeof(_ffi._TfTableViewV1) == 40
    assert ctypes.sizeof(_ffi._TfOwnedDenseV1) == 48
    limits = tranfi.safe_transform_limits()
    assert limits.max_recipe_bytes == 1_048_576
    assert limits.max_plan_bytes == 67_108_864
    assert limits.max_output_elements_per_call == 134_217_728
    limit_values = limits.to_dict()
    assert limit_values['max_live_handles'] == 65_535
    assert len(limit_values) == 22
    for name in limit_values:
        with pytest.raises(tranfi.TranfiTransformError) as caught:
            tranfi.TransformLimits(**{name: 0})
        assert caught.value.code == 100
    with pytest.raises(TypeError):
        tranfi.TransformLimits(unknown_limit=1)


@pytest.mark.parametrize('case', SUPPORTED_CASES, ids=lambda case: case['id'])
def test_semantic_vectors_chunk_plan_and_apply_parity(case):
    input_dtype = case.get('inputDtype', 'float64')
    input_schema = SCHEMA32 if input_dtype == 'float32' else SCHEMA64
    array_code = 'f' if input_dtype == 'float32' else 'd'
    values = [double_from_bits(row[0]) for row in case['analyze']['rows']]
    apply_values = [double_from_bits(row[0]) for row in case['apply']['rows']]
    expected = [cell for row in case['apply']['expectedRows'] for cell in row]
    expected_columns = case['apply'].get('expectedColumns', 1)
    reference_blob = None
    for split in case['analyze']['chunkSplits']:
        with tranfi.TransformRecipe.from_json(recipe_text(case['recipe'])) as recipe:
            with recipe.analyzer(input_schema) as analyzer:
                offset = 0
                for count in split:
                    analyzer.push(make_table(
                        values[offset:offset + count], dtype=array_code))
                    offset += count
                assert offset == len(values)
                with analyzer.finalize() as plan:
                    blob = plan.to_bytes()
                    if reference_blob is None:
                        reference_blob = blob
                    else:
                        assert blob == reference_blob
                    assert plan.schema_json('input') == (
                        ('[{"dtype":"' + input_dtype
                         + '","id":"x0","name":"x0"}]').encode())
                    assert recipe.sha256(input_schema) == plan.recipe_sha256()
                    assert len(plan.recipe_sha256()) == 64
                    assert all(c in '0123456789abcdef'
                               for c in plan.recipe_sha256())
                    if (case['recipe'] == 'numeric_none_none' and
                            input_dtype == 'float64'):
                        assert plan.recipe_sha256() == (
                            '36ac3b895d115e555f2be125976788d4'
                            'e2a3325b644cc4024b3beb0558d22cb9')
                    with tranfi.TransformPlan.from_bytes(blob) as imported:
                        assert imported.recipe_sha256() == plan.recipe_sha256()
                    if case['expectedPlan'].get('outputIds'):
                        output_schema = json.loads(plan.schema_json('output'))
                        assert [field['id'] for field in output_schema] == (
                            case['expectedPlan']['outputIds'])
                        encode = VECTORS['recipes'][case['recipe']][
                            'columns'][0]['categorical']['encode']['op']
                        if encode == 'onehot':
                            assert [field['role'] for field in output_schema] == (
                                ['onehot'] * len(output_schema))
                            categories = [
                                {'t': ('f32' if input_dtype == 'float32'
                                       else 'f64'), 'v': bits}
                                for bits in case['expectedPlan']['categories']]
                            if case['expectedPlan']['otherOrdinal'] is not None:
                                categories.append({'t': 'other'})
                            assert [field['category']
                                    for field in output_schema] == categories
                        elif encode == 'label':
                            assert [field['role'] for field in output_schema] == [
                                'label']
                            assert [field['category']
                                    for field in output_schema] == [None]
                        else:
                            assert [field['role'] for field in output_schema] == [
                                'value']
                            assert [field['category']
                                    for field in output_schema] == [None]
                    with plan.apply(input_schema) as apply:
                        result = apply.run(make_table(
                            apply_values, dtype=array_code))
                        assert result.rows == len(apply_values)
                        assert result.columns == expected_columns
                        actual = [double_bits(value) for value in result.data]
                        assert actual == expected
    with tranfi.TransformPlan.from_bytes(reference_blob) as loaded:
        assert loaded.to_bytes() == reference_blob


def test_invalid_input_after_inference_is_terminal():
    with tranfi.TransformRecipe.from_json(recipe_text('infer_two_categories')) as recipe:
        with recipe.analyzer(SCHEMA64) as analyzer:
            analyzer.push(make_table([sys.float_info.max, -sys.float_info.max]))
            with pytest.raises(tranfi.TranfiTransformError) as caught:
                analyzer.push(make_table([math.inf]))
            assert caught.value.code == 107
            with pytest.raises(tranfi.TranfiTransformError) as terminal:
                analyzer.push(make_table([1.]))
            assert terminal.value.code == 112


def test_empty_analysis_preserves_insufficient_data_code():
    for case_id in ('empty-analysis-insufficient',
                    'infer-zero-rows-insufficient'):
        case = next(
            item for item in VECTORS['semanticCases']
            if item['id'] == case_id)
        with tranfi.TransformRecipe.from_json(
                recipe_text(case['recipe'])) as recipe:
            with recipe.analyzer(SCHEMA64) as analyzer:
                analyzer.push(make_table([]))
                with pytest.raises(tranfi.TranfiTransformError) as caught:
                    analyzer.finalize()
                assert caught.value.code == case['expectedError']['code']
                with pytest.raises(tranfi.TranfiTransformError) as terminal:
                    analyzer.finalize()
                assert terminal.value.code == 112


def test_inference_host_category_bounds_are_preflighted():
    for limits in (
            tranfi.TransformLimits(max_categories_per_column=1),
            tranfi.TransformLimits(max_total_categories=1)):
        with pytest.raises(tranfi.TranfiTransformError) as caught:
            tranfi.TransformRecipe.from_json(
                recipe_text('infer_two_categories'), limits=limits)
        assert caught.value.code == 104

    exact = tranfi.TransformLimits(
        max_categories_per_column=2, max_total_categories=2)
    with tranfi.TransformRecipe.from_json(
            recipe_text('infer_two_categories'), limits=exact) as recipe:
        with pytest.raises(tranfi.TranfiTransformError) as caught:
            recipe.analyzer(
                SCHEMA64,
                limits=tranfi.TransformLimits(max_categories_per_column=1))
        assert caught.value.code == 104
        with recipe.analyzer(SCHEMA64, limits=exact) as analyzer:
            analyzer.push(make_table([0.0, 1.0, 2.0]))
            with analyzer.finalize() as plan:
                with plan.apply(SCHEMA64) as apply:
                    assert list(apply.run(make_table([float('nan')])).data) == [1.0]


def test_categorical_mode_errors_limits_and_float32():
    for case_id in (
            'categorical-mode-all-missing-error',
            'categorical-mode-empty-analysis-zero-policy',
            'categorical-mode-label-sentinel-collision',
            'categorical-none-discovered-empty-insufficient'):
        case = next(item for item in VECTORS['semanticCases']
                    if item['id'] == case_id)
        values = [double_from_bits(row[0]) for row in case['analyze']['rows']]
        with tranfi.TransformRecipe.from_json(
                recipe_text(case['recipe'])) as recipe:
            with recipe.analyzer(SCHEMA64) as analyzer:
                analyzer.push(make_table(values))
                with pytest.raises(tranfi.TranfiTransformError) as caught:
                    analyzer.finalize()
                assert caught.value.code == case['expectedError']['code']
                with pytest.raises(tranfi.TranfiTransformError) as terminal:
                    analyzer.finalize()
                assert terminal.value.code == 112

    for case_id in (
            'categorical-mode-label-unknown-error',
            'categorical-mode-onehot-unknown-error',
            'categorical-none-label-error-missing',
            'categorical-none-onehot-error-missing'):
        case = next(
            item for item in VECTORS['semanticCases']
            if item['id'] == case_id)
        with tranfi.TransformRecipe.from_json(
                recipe_text(case['recipe'])) as recipe:
            with recipe.analyzer(SCHEMA64) as analyzer:
                analyzer.push(make_table([
                    double_from_bits(row[0])
                    for row in case['analyze']['rows']]))
                with analyzer.finalize() as plan:
                    with plan.apply(SCHEMA64) as apply:
                        with pytest.raises(
                                tranfi.TranfiTransformError) as caught:
                            apply.run(make_table([
                                double_from_bits(row[0])
                                for row in case['apply']['rows']]))
                        assert caught.value.code == 108
                        with pytest.raises(
                                tranfi.TranfiTransformError) as terminal:
                            apply.run(make_table([1.0]))
                        assert terminal.value.code == 112

    for sentinel in (-9_007_199_254_740_991, 9_007_199_254_740_991):
        config = json.loads(recipe_text('categorical_mode_label_sentinel'))
        config['columns'][0]['categorical']['encode']['sentinelLabel'] = sentinel
        with tranfi.TransformRecipe.from_json(
                json.dumps(config, separators=(',', ':'))):
            pass
    for sentinel in (0.5, 9_007_199_254_740_992):
        config = json.loads(recipe_text('categorical_mode_label_sentinel'))
        config['columns'][0]['categorical']['encode']['sentinelLabel'] = sentinel
        with pytest.raises(tranfi.TranfiTransformError) as caught:
            tranfi.TransformRecipe.from_json(
                json.dumps(config, separators=(',', ':')))
        assert caught.value.code == 101

    config = json.loads(recipe_text('categorical_mode_label_error'))
    config['columns'][0]['sourceId'] = 'a'
    second = json.loads(json.dumps(config['columns'][0]))
    second['sourceId'] = 'a%3Alabel'
    config['columns'].append(second)
    collision_schema = [
        {'id': 'a', 'name': 'first', 'dtype': 'float64'},
        {'id': 'a%3Alabel', 'name': 'second', 'dtype': 'float64'},
    ]
    with tranfi.TransformRecipe.from_json(
            json.dumps(config, separators=(',', ':'))) as recipe:
        with recipe.analyzer(collision_schema) as analyzer:
            analyzer.push({
                'rows': 1,
                'columns': [array('d', [0.0]), array('d', [0.0])],
            })
            with pytest.raises(tranfi.TranfiTransformError) as caught:
                analyzer.finalize()
            assert caught.value.code == 102
            with pytest.raises(tranfi.TranfiTransformError) as terminal:
                analyzer.finalize()
            assert terminal.value.code == 112

    with tranfi.TransformRecipe.from_json(
            recipe_text('categorical_mode_none')) as recipe:
        with recipe.analyzer(SCHEMA64) as analyzer:
            analyzer.push(make_table([1.0, 2.0]))
            with analyzer.finalize() as plan:
                with plan.apply(SCHEMA64) as apply:
                    with pytest.raises(tranfi.TranfiTransformError) as caught:
                        apply.run(make_table([3.0]))
                    assert caught.value.code == 108
                    with pytest.raises(tranfi.TranfiTransformError) as terminal:
                        apply.run(make_table([1.0]))
                    assert terminal.value.code == 112

        limits = tranfi.TransformLimits(max_categories_per_column=2)
        with recipe.analyzer(SCHEMA64, limits=limits) as analyzer:
            with pytest.raises(tranfi.TranfiTransformError) as caught:
                analyzer.push(make_table([1.0, 2.0, 3.0]))
            assert caught.value.code == 104
            with pytest.raises(tranfi.TranfiTransformError) as terminal:
                analyzer.push(make_table([1.0]))
            assert terminal.value.code == 112

    with tranfi.TransformRecipe.from_json(
            recipe_text('categorical_mode_none')) as recipe:
        with recipe.analyzer(SCHEMA32) as analyzer:
            analyzer.push(make_table([-0.0, 0.0, 1.0, 1.0], dtype='f'))
            with analyzer.finalize() as plan:
                payload = json.loads(plan.to_bytes()[52:])
                categories = payload['steps'][0]['categorical']['categories']
                assert categories == [
                    {'t': 'f32', 'v': '00000000'},
                    {'t': 'f32', 'v': '3f800000'},
                ]
                with plan.apply(SCHEMA32) as apply:
                    result = apply.run(make_table([-0.0, float('nan')], dtype='f'))
                    assert [double_bits(value) for value in result.data] == [
                        '8000000000000000', '0000000000000000']

    with tranfi.TransformRecipe.from_json(
            recipe_text('categorical_mode_label_other')) as recipe:
        with recipe.analyzer(SCHEMA32) as analyzer:
            analyzer.push(make_table([2.0, 1.0, 2.0], dtype='f'))
            with analyzer.finalize() as plan:
                with plan.apply(SCHEMA32) as apply:
                    result = apply.run(make_table(
                        [1.0, 3.0, float('nan')], dtype='f'))
                    assert [double_bits(value) for value in result.data] == [
                        '0000000000000000', '4000000000000000',
                        '3ff0000000000000',
                    ]

    analyze_values = [
        float32_from_bits(value)
        for value in (0x00000001, 0x80000001, 0x00000000)
    ]
    apply_values = [
        float32_from_bits(value)
        for value in (0x7FC00000, 0x80000001, 0x00000000, 0x00000001)
    ]
    with tranfi.TransformRecipe.from_json(
            recipe_text('categorical_mode_none')) as recipe:
        with recipe.analyzer(SCHEMA32) as analyzer:
            analyzer.push(make_table(analyze_values, dtype='f'))
            with analyzer.finalize() as plan:
                payload = json.loads(plan.to_bytes()[52:])
                assert payload['steps'][0]['categorical']['categories'] == [
                    {'t': 'f32', 'v': '80000001'},
                    {'t': 'f32', 'v': '00000000'},
                    {'t': 'f32', 'v': '00000001'},
                ]
                with plan.apply(SCHEMA32) as apply:
                    result = apply.run(make_table(apply_values, dtype='f'))
                    assert [double_bits(value) for value in result.data] == [
                        'b6a0000000000000', 'b6a0000000000000',
                        '0000000000000000', '36a0000000000000',
                    ]


def test_onehot_exact_limits_and_unicode():
    values = list(range(11))
    source_id = 'é:🔥'
    config = json.loads(recipe_text('categorical_mode_onehot_all_zero'))
    config['columns'][0]['sourceId'] = source_id
    schema = [{'id': source_id, 'name': source_id, 'dtype': 'float64'}]
    with tranfi.TransformRecipe.from_json(
            json.dumps(config, separators=(',', ':'))) as recipe:
        with recipe.analyzer(schema) as analyzer:
            analyzer.push(make_table(values))
            with analyzer.finalize() as plan:
                output = json.loads(plan.schema_json('output'))
                assert len(output) == 11
                assert output[10]['id'] == (
                    '%C3%A9%3A%F0%9F%94%A5%3Aonehot%3A10')
                assert output[10]['name'] == output[10]['id']
                with plan.apply(schema) as apply:
                    result = apply.run(make_table([10.0]))
                    assert result.columns == 11
                    assert list(result.data) == [
                        0.0, 0.0, 0.0, 0.0, 0.0, 0.0,
                        0.0, 0.0, 0.0, 0.0, 1.0,
                    ]

    analyze_values = [1.0, 2.0]
    apply_values = [1.0, 3.0]
    with tranfi.TransformRecipe.from_json(
            recipe_text('categorical_mode_onehot_other')) as recipe:
        with recipe.analyzer(SCHEMA64) as analyzer:
            analyzer.push(make_table(analyze_values))
            with analyzer.finalize() as plan:
                blob = plan.to_bytes()
                with pytest.raises(tranfi.TranfiTransformError) as caught:
                    tranfi.TransformPlan.from_bytes(
                        blob,
                        limits=tranfi.TransformLimits(
                            max_output_elements_per_call=134_217_727))
                assert caught.value.code == 104
                with tranfi.TransformPlan.from_bytes(
                        blob,
                        limits=tranfi.TransformLimits(
                            max_output_elements_per_call=134_217_728)):
                    pass
                with plan.apply(
                        SCHEMA64,
                        limits=tranfi.TransformLimits(
                            max_output_elements_per_call=5)) as apply:
                    with pytest.raises(
                            tranfi.TranfiTransformError) as caught:
                        apply.run(make_table(apply_values))
                    assert caught.value.code == 104
                with plan.apply(
                        SCHEMA64,
                        limits=tranfi.TransformLimits(
                            max_output_elements_per_call=6)) as apply:
                    assert len(apply.run(make_table(apply_values)).data) == 6

    for semantic_limit in (5, 6):
        config = json.loads(recipe_text('categorical_mode_onehot_other'))
        config['semanticLimits'][
            'maxOutputElementsPerApply'] = semantic_limit
        with tranfi.TransformRecipe.from_json(
                json.dumps(config, separators=(',', ':'))) as recipe:
            with recipe.analyzer(SCHEMA64) as analyzer:
                analyzer.push(make_table(analyze_values))
                with analyzer.finalize() as plan:
                    with plan.apply(SCHEMA64) as apply:
                        if semantic_limit == 5:
                            with pytest.raises(
                                    tranfi.TranfiTransformError) as caught:
                                apply.run(make_table(apply_values))
                            assert caught.value.code == 104
                        else:
                            assert len(apply.run(
                                make_table(apply_values)).data) == 6


def test_median_errors_and_retained_state_limits():
    case = next(
        item for item in VECTORS['semanticCases']
        if item['id'] == 'numeric-all-missing-error-median')
    values = [double_from_bits(row[0]) for row in case['analyze']['rows']]
    with tranfi.TransformRecipe.from_json(
            recipe_text(case['recipe'])) as recipe:
        with recipe.analyzer(SCHEMA64) as analyzer:
            analyzer.push(make_table(values))
            with pytest.raises(tranfi.TranfiTransformError) as caught:
                analyzer.finalize()
            assert caught.value.code == case['expectedError']['code']

        limits = tranfi.TransformLimits(max_allocations_per_session=8)
        with recipe.analyzer(SCHEMA64, limits=limits) as analyzer:
            with pytest.raises(tranfi.TranfiTransformError) as caught:
                analyzer.push(make_table([1.0]))
            assert caught.value.code == 104
            with pytest.raises(tranfi.TranfiTransformError) as terminal:
                analyzer.push(make_table([1.0]))
            assert terminal.value.code == 112


def test_f32_validity_readonly_and_parent_lifetimes():
    schema = [{'id': 'x0', 'name': 'feature', 'dtype': 'float32'}]
    config = json.loads(recipe_text('numeric_median_none'))
    recipe = tranfi.TransformRecipe.from_json(
        json.dumps(config, separators=(',', ':')))
    analyzer = recipe.analyzer(schema)
    recipe.close()
    source = array('f', [1.0, 99.0, 3.0])
    analyzer.push({
        'rows': 3,
        'columns': [{
            'data': memoryview(source).toreadonly(),
            'validity': b'\x05',
        }],
    })
    plan = analyzer.finalize()
    analyzer.close()
    apply = plan.apply(schema)
    plan.close()
    result = apply.run({
        'rows': 3,
        'columns': [{'data': array('f', [1.0, float('nan'), 3.0])}],
    })
    assert [double_bits(value) for value in result.data] == [
        '3ff0000000000000', '4000000000000000', '4008000000000000']
    apply.close()
    apply.close()


def test_python_buffers_require_native_endianness():
    foreign_type = (ctypes.c_double.__ctype_be__
                    if sys.byteorder == 'little'
                    else ctypes.c_double.__ctype_le__)
    foreign_values = (foreign_type * 2)(1.0, 2.0)
    native_values = (ctypes.c_double * 2)(1.0, 2.0)
    with tranfi.TransformRecipe.from_json(
            recipe_text('numeric_none_none')) as recipe:
        with recipe.analyzer(SCHEMA64) as analyzer:
            with pytest.raises(TypeError, match='native-endian'):
                analyzer.push({'rows': 2, 'columns': [foreign_values]})
            analyzer.push({'rows': 2, 'columns': [native_values]})
            with analyzer.finalize() as plan:
                with plan.apply(SCHEMA64) as apply:
                    with pytest.raises(TypeError, match='native-endian'):
                        apply.run({'rows': 2, 'columns': [foreign_values]})
                    result = apply.run({
                        'rows': 2, 'columns': [native_values]})
                    assert list(result.data) == [1.0, 2.0]


def test_zero_rows_and_operational_limit():
    with tranfi.TransformRecipe.from_json(
            recipe_text('numeric_none_none')) as recipe:
        with recipe.analyzer(SCHEMA64) as analyzer:
            analyzer.push(make_table([1.0]))
            with analyzer.finalize() as plan:
                with plan.apply(SCHEMA64) as apply:
                    source = array('d', [7.0, 8.0])
                    for view in (
                            memoryview(source)[:0],
                            memoryview(source)[1:1]):
                        result = apply.run({'rows': 0, 'columns': [view]})
                        assert result.rows == 0 and result.columns == 1
                        assert list(result.data) == []
                    result = apply.run(make_table([2.0]))
                    assert list(result.data) == [2.0]
                    result = apply.run(make_table([]))
                    assert result.rows == 0 and result.columns == 1
                    assert list(result.data) == []
                limits = tranfi.TransformLimits(max_apply_rows=1)
                with plan.apply(SCHEMA64, limits=limits) as apply:
                    with pytest.raises(tranfi.TranfiTransformError) as caught:
                        apply.run(make_table([1.0, 2.0]))
                    assert caught.value.code == 104

                with plan.apply(SCHEMA64) as apply:
                    with pytest.raises(tranfi.TranfiTransformError) as caught:
                        apply.run({
                            'rows': 0,
                            'columns': [array('d', [1.0])],
                        })
                    assert caught.value.code == 100
                    result = apply.run(make_table([3.0]))
                    assert list(result.data) == [3.0]


@pytest.mark.parametrize('keys', sorted(set(permutations('abbc')) | set(permutations('abbcd'))))
def test_duplicate_recipe_keys_are_rejected_before_schema_validation(keys):
    text = '{' + ','.join(f'"{key}":{i}' for i, key in enumerate(keys)) + '}'
    with pytest.raises(tranfi.TranfiTransformError, match='duplicate JSON object key') as caught:
        tranfi.TransformRecipe.from_json(text)
    assert caught.value.code == 101


@pytest.mark.parametrize('keys', sorted(permutations('abc')))
def test_unsorted_odd_key_count_objects_do_not_overflow(keys):
    text = '{' + ','.join(f'"{key}":{i}' for i, key in enumerate(keys)) + '}'
    with pytest.raises(tranfi.TranfiTransformError, match='invalid recipe header') as caught:
        tranfi.TransformRecipe.from_json(text)
    assert caught.value.code == 101


def test_python_unicode_schema_parity():
    for invalid in ('\ud800', '\udc00'):
        with pytest.raises(UnicodeEncodeError):
            tranfi.TransformRecipe.from_json(invalid)
        with tranfi.TransformRecipe.from_json(
                recipe_text('numeric_none_none')) as recipe:
            with pytest.raises(UnicodeEncodeError):
                recipe.analyzer([{
                    'id': 'x0', 'name': invalid, 'dtype': 'float64'}])
            with pytest.raises(UnicodeEncodeError):
                recipe.analyzer([{
                    'id': invalid, 'name': 'x0', 'dtype': 'float64'}])

    astral_id = 'x\U0001f600'
    astral_name = 'feature\U0001f680'
    config = json.loads(recipe_text('numeric_none_none'))
    config['columns'][0]['sourceId'] = astral_id
    text = json.dumps(config, ensure_ascii=False, separators=(',', ':'))
    schema = [{'id': astral_id, 'name': astral_name, 'dtype': 'float64'}]
    with tranfi.TransformRecipe.from_json(text) as recipe:
        with recipe.analyzer(schema) as analyzer:
            analyzer.push(make_table([1.0]))
            with analyzer.finalize() as plan:
                expected = json.dumps([{
                    'dtype': 'float64', 'id': astral_id, 'name': astral_name,
                }], ensure_ascii=False, separators=(',', ':')).encode('utf-8')
                assert plan.schema_json('input') == expected


def test_python_transferred_handles_are_destroyed_on_wrapper_failure(monkeypatch):
    module = importlib.import_module('tranfi.transform')
    lib = _ffi._load_lib()

    def count_destroy(name):
        original = getattr(lib, name)
        calls = []

        def counting(pointer):
            calls.append(1)
            original(pointer)

        monkeypatch.setattr(lib, name, counting)
        return original, calls

    original, calls = count_destroy('tf_transform_recipe_destroy')

    class FailingRecipe(module.TransformRecipe):
        def __init__(self, *args):
            del args
            assert not self._handle.value
            raise MemoryError('injected recipe wrapper failure')

    with pytest.raises(MemoryError):
        FailingRecipe.from_json(recipe_text('numeric_none_none'))
    assert calls == [1]
    monkeypatch.setattr(lib, 'tf_transform_recipe_destroy', original)

    with tranfi.TransformRecipe.from_json(
            recipe_text('numeric_none_none')) as recipe:
        original_constructor = module.TransformAnalyzer
        original, calls = count_destroy('tf_transform_analyzer_destroy')
        monkeypatch.setattr(
            module, 'TransformAnalyzer',
            lambda *args: (_ for _ in ()).throw(
                MemoryError('injected analyzer wrapper failure')))
        with pytest.raises(MemoryError):
            recipe.analyzer(SCHEMA64)
        assert calls == [1]
        monkeypatch.setattr(module, 'TransformAnalyzer', original_constructor)
        monkeypatch.setattr(lib, 'tf_transform_analyzer_destroy', original)

        with recipe.analyzer(SCHEMA64) as analyzer:
            analyzer.push(make_table([1.0]))
            original_constructor = module.TransformPlan
            original, calls = count_destroy('tf_transform_plan_destroy')
            monkeypatch.setattr(
                module, 'TransformPlan',
                lambda *args: (_ for _ in ()).throw(
                    MemoryError('injected plan wrapper failure')))
            with pytest.raises(MemoryError):
                analyzer.finalize()
            assert calls == [1]
            monkeypatch.setattr(module, 'TransformPlan', original_constructor)
            monkeypatch.setattr(lib, 'tf_transform_plan_destroy', original)
            with pytest.raises(tranfi.TranfiTransformError) as terminal:
                analyzer.finalize()
            assert terminal.value.code == 112

    with tranfi.TransformRecipe.from_json(
            recipe_text('numeric_none_none')) as recipe:
        with recipe.analyzer(SCHEMA64) as analyzer:
            analyzer.push(make_table([1.0]))
            with analyzer.finalize() as plan:
                plan_bytes = plan.to_bytes()
                original, calls = count_destroy('tf_transform_plan_destroy')

                class FailingPlan(module.TransformPlan):
                    def __init__(self, *args):
                        del args
                        assert not self._handle.value
                        raise MemoryError('injected imported-plan wrapper failure')

                with pytest.raises(MemoryError):
                    FailingPlan.from_bytes(plan_bytes)
                assert calls == [1]
                monkeypatch.setattr(lib, 'tf_transform_plan_destroy', original)

                original_constructor = module.TransformApply
                original, calls = count_destroy('tf_transform_apply_destroy')
                monkeypatch.setattr(
                    module, 'TransformApply',
                    lambda *args: (_ for _ in ()).throw(
                        MemoryError('injected apply wrapper failure')))
                with pytest.raises(MemoryError):
                    plan.apply(SCHEMA64)
                assert calls == [1]
                monkeypatch.setattr(module, 'TransformApply', original_constructor)
                monkeypatch.setattr(lib, 'tf_transform_apply_destroy', original)


def test_python_post_c_output_failure_closes_apply(monkeypatch):
    module = importlib.import_module('tranfi.transform')
    with tranfi.TransformRecipe.from_json(
            recipe_text('numeric_none_none')) as recipe:
        with recipe.analyzer(SCHEMA64) as analyzer:
            analyzer.push(make_table([1.0]))
            with analyzer.finalize() as plan:
                limits = tranfi.TransformLimits(max_apply_rows=1)
                with plan.apply(SCHEMA64, limits=limits) as apply:
                    input_table = make_table([2.0])
                    original_array = module.array

                    def fail_array(*args, **kwargs):
                        del args, kwargs
                        raise MemoryError('injected output materialization failure')

                    monkeypatch.setattr(module, 'array', fail_array)
                    with pytest.raises(MemoryError):
                        apply.run(input_table)
                    monkeypatch.setattr(module, 'array', original_array)
                    with pytest.raises(tranfi.TranfiTransformError) as terminal:
                        apply.run(input_table)
                    assert terminal.value.code == 112


def test_stable_error_codes_and_closed_state():
    with pytest.raises(tranfi.TranfiTransformError) as caught:
        tranfi.TransformRecipe.from_json('{}')
    assert caught.value.code == 101

    recipe = tranfi.TransformRecipe.from_json(recipe_text('numeric_none_none'))
    with pytest.raises(tranfi.TranfiTransformError) as caught:
        recipe.analyzer([{'id': 'wrong', 'name': 'wrong', 'dtype': 'float64'}])
    assert caught.value.code == 102
    recipe.close()
    with pytest.raises(tranfi.TranfiTransformError) as caught:
        recipe.analyzer(SCHEMA64)
    assert caught.value.code == 112

    with pytest.raises(tranfi.TranfiTransformError) as caught:
        tranfi.TransformPlan.from_bytes(b'not-a-plan')
    assert caught.value.code == 106

    recipe = tranfi.TransformRecipe.from_json(recipe_text('numeric_none_none'))
    analyzer = recipe.analyzer(SCHEMA64)
    with pytest.raises(tranfi.TranfiTransformError) as caught:
        analyzer.push(make_table([math.inf]))
    assert caught.value.code == 107
    analyzer.close()
    recipe.close()


def test_cross_thread_in_call_cancellation_and_retention():
    token = tranfi.TransformCancelToken()
    assert not token.requested
    recipe = tranfi.TransformRecipe.from_json(
        recipe_text('numeric_none_none'))
    analyzer = recipe.analyzer(SCHEMA64, cancel_token=token)
    rows = 8 * 1024 * 1024
    values = array('d', [0.0]) * rows
    start = threading.Event()

    def request_after_entry():
        start.wait()
        time.sleep(0.01)
        token.request()

    canceller = threading.Thread(target=request_after_entry)
    canceller.start()
    start.set()
    with pytest.raises(tranfi.TranfiTransformError) as caught:
        analyzer.push({'rows': rows, 'columns': [values]})
    canceller.join()
    assert caught.value.code == 109
    assert token.requested
    with pytest.raises(tranfi.TranfiTransformError) as terminal:
        analyzer.push(make_table([1.0]))
    assert terminal.value.code == 112
    analyzer.close()
    recipe.close()

    with tranfi.TransformRecipe.from_json(
            recipe_text('numeric_none_none')) as checked_recipe:
        with pytest.raises(TypeError):
            checked_recipe.analyzer(SCHEMA64, cancel_token=object())


@pytest.fixture
def cancel_at_native_poll(monkeypatch):
    transform = importlib.import_module('tranfi.transform')
    original = transform._poll_cancel_flag
    active = {}

    @_ffi._TRANSFORM_CANCEL_CALLBACK
    def coordinated_poll(user):
        result = original(user)
        token = active.get('token')
        if token is not None and user == ctypes.addressof(token._state):
            # Keep the call in progress until the requesting thread observes a
            # native poll. Otherwise a fast finalize can legally finish first.
            deadline = time.monotonic() + 5
            while not token.requested and time.monotonic() < deadline:
                time.sleep(0)
            return int(token.requested)
        return result

    monkeypatch.setattr(transform, '_poll_cancel_flag', coordinated_poll)

    def check(token, action):
        active['token'] = token
        try:
            assert_in_call_cancelled(token, action)
        finally:
            active.clear()

    return check


def test_cancellation_reaches_import_finalize_and_apply(cancel_at_native_poll):
    recipe_json, schema, limits = large_cancellation_fixture()
    with tranfi.TransformRecipe.from_json(
            recipe_json, limits=limits) as recipe:
        with recipe.analyzer(schema, limits=limits) as analyzer:
            analyzer.push(make_table([1.0]))
            with analyzer.finalize() as plan:
                plan_bytes = plan.to_bytes(limits=limits)
                exact_string_bytes = len(schema[0]['id'].encode('utf-8'))
                restrictive = tranfi.TransformLimits(
                    max_recipe_bytes=limits.max_recipe_bytes,
                    max_string_bytes=exact_string_bytes - 1)
                with pytest.raises(tranfi.TranfiTransformError) as caught:
                    plan.to_bytes(limits=restrictive)
                assert caught.value.code == 104
                with pytest.raises(tranfi.TranfiTransformError) as caught:
                    plan.schema_json('input', limits=restrictive)
                assert caught.value.code == 104
                exact = tranfi.TransformLimits(
                    max_recipe_bytes=limits.max_recipe_bytes,
                    max_string_bytes=exact_string_bytes)
                assert plan.to_bytes(limits=exact) == plan_bytes

    finalize_token = tranfi.TransformCancelToken()
    with tranfi.TransformRecipe.from_json(
            recipe_json, limits=limits) as recipe:
        with recipe.analyzer(
                schema, limits=limits,
                cancel_token=finalize_token) as analyzer:
            analyzer.push(make_table([1.0]))
            cancel_at_native_poll(finalize_token, analyzer.finalize)
            with pytest.raises(tranfi.TranfiTransformError) as terminal:
                analyzer.finalize()
            assert terminal.value.code == 112

    import_token = tranfi.TransformCancelToken()
    cancel_at_native_poll(
        import_token,
        lambda: tranfi.TransformPlan.from_bytes(
            plan_bytes, limits=limits, cancel_token=import_token))

    with tranfi.TransformPlan.from_bytes(
            plan_bytes, limits=limits) as plan:
        apply_token = tranfi.TransformCancelToken()
        with plan.apply(
                schema, limits=limits, cancel_token=apply_token) as apply:
            rows = 4 * 1024 * 1024
            values = array('d', [0.0]) * rows
            cancel_at_native_poll(
                apply_token,
                lambda: apply.run({'rows': rows, 'columns': [values]}))
            with pytest.raises(tranfi.TranfiTransformError) as terminal:
                apply.run(make_table([1.0]))
            assert terminal.value.code == 112


def test_python_preflights_limits_before_c_transport():
    lib = _ffi._load_lib()

    def assert_not_called(name, action):
        original = getattr(lib, name)
        calls = []

        def unexpected(*args):
            calls.append(args)
            return 199

        setattr(lib, name, unexpected)
        try:
            with pytest.raises(tranfi.TranfiTransformError) as caught:
                action()
            assert caught.value.code == 104
            assert not calls
        finally:
            setattr(lib, name, original)

    assert_not_called(
        'tf_transform_recipe_from_json',
        lambda: tranfi.TransformRecipe.from_json(
            b'{}', limits=tranfi.TransformLimits(max_recipe_bytes=1)))

    with tranfi.TransformRecipe.from_json(
            recipe_text('numeric_none_none')) as recipe:
        assert_not_called(
            'tf_transform_analyzer_create',
            lambda: recipe.analyzer(
                [*SCHEMA64, {'id': 'x1', 'dtype': 'float64'}],
                limits=tranfi.TransformLimits(max_input_columns=1)))
        assert_not_called(
            'tf_transform_analyzer_create',
            lambda: recipe.analyzer(
                [{'id': '🔥', 'name': 'x0', 'dtype': 'float64'}],
                limits=tranfi.TransformLimits(max_string_bytes=3)))
        limits = tranfi.TransformLimits(
            max_analyzer_rows=1, max_analyzer_input_bytes=8)
        with recipe.analyzer(SCHEMA64, limits=limits) as analyzer:
            assert_not_called(
                'tf_transform_analyzer_push',
                lambda: analyzer.push(make_table([1.0, 2.0])))
            analyzer.push(make_table([1.0]))
            with analyzer.finalize() as plan:
                plan_bytes = plan.to_bytes()
                assert_not_called(
                    'tf_transform_plan_import',
                    lambda: tranfi.TransformPlan.from_bytes(
                        plan_bytes,
                        limits=tranfi.TransformLimits(
                            max_plan_bytes=len(plan_bytes) - 1)))


def test_python_cancels_during_readonly_transport_copy():
    token = tranfi.TransformCancelToken()
    values = memoryview(
        array('d', [0.0]) * (4 * 1024 * 1024)).toreadonly()
    with tranfi.TransformRecipe.from_json(
            recipe_text('numeric_none_none')) as recipe:
        analyzer = recipe.analyzer(SCHEMA64, cancel_token=token)
        assert_in_call_cancelled(
            token,
            lambda: analyzer.push({
                'rows': len(values),
                'columns': [values],
            }),
            after_polls=6)
        with pytest.raises(tranfi.TranfiTransformError) as terminal:
            analyzer.push(make_table([1.0]))
        assert terminal.value.code == 112
        analyzer.close()


def test_python_cancels_during_schema_encoding():
    recipe_json, schema, limits = large_cancellation_fixture()
    token = tranfi.TransformCancelToken()
    with tranfi.TransformRecipe.from_json(
            recipe_json, limits=limits) as recipe:
        assert_in_call_cancelled(
            token,
            lambda: recipe.analyzer(
                schema, limits=limits, cancel_token=token),
            after_polls=6)
        with recipe.analyzer(schema, limits=limits) as analyzer:
            analyzer.push(make_table([1.0]))


def test_python_size_t_boundaries_do_not_wrap():
    size_max = ctypes.c_size_t(-1).value
    aligned_max = size_max - size_max % ctypes.sizeof(ctypes.c_double)
    limits = tranfi.TransformLimits(max_analyzer_rows=size_max)
    with tranfi.TransformRecipe.from_json(
            recipe_text('numeric_none_none')) as recipe:
        with recipe.analyzer(SCHEMA64, limits=limits) as analyzer:
            with pytest.raises(OverflowError, match='table rows'):
                analyzer.push({
                    'rows': size_max + 1,
                    'columns': [array('d')],
                })
            with pytest.raises(OverflowError, match='data span'):
                analyzer.push({
                    'rows': size_max,
                    'columns': [array('d')],
                })
            with pytest.raises(OverflowError, match='stride_bytes'):
                analyzer.push({
                    'rows': 1,
                    'columns': [{
                        'data': array('d', [1.0]),
                        'stride_bytes': size_max + 1,
                    }],
                })
            analyzer.push({
                'rows': 1,
                'columns': [{
                    'data': array('d', [1.0]),
                    'stride_bytes': aligned_max,
                }],
            })

    with tranfi.TransformRecipe.from_json(
            recipe_text('numeric_none_none')) as recipe:
        with recipe.analyzer(SCHEMA64) as analyzer:
            with pytest.raises(OverflowError, match='validity_bit_offset'):
                analyzer.push({
                    'rows': 1,
                    'columns': [{
                        'data': array('d', [1.0]),
                        'validity': b'\x01',
                        'validity_bit_offset': size_max + 1,
                    }],
                })
            with pytest.raises(OverflowError, match='validity_bit_stride'):
                analyzer.push({
                    'rows': 1,
                    'columns': [{
                        'data': array('d', [1.0]),
                        'validity': b'\x01',
                        'validity_bit_stride': size_max + 1,
                    }],
                })
            analyzer.push({
                'rows': 1,
                'columns': [{
                    'data': array('d', [1.0]),
                    'validity': b'\x01',
                    'validity_bit_stride': size_max,
                }],
            })


def fixed_recipe(values=(0.0, 2.0, 5.0), *, encode='label', impute='mode',
                 unknown='sentinel', all_missing='error', dtype='f64'):
    recipe = json.loads(json.dumps(VECTORS['recipes']['categorical_mode_label_sentinel']))
    branch = recipe['columns'][0]['categorical']
    branch['encode'] = {
        'op': encode,
        'categories': [{'t': dtype, 'v': struct.pack('>d' if dtype == 'f64' else '>f', value).hex()}
                       for value in values],
        'unknown': None if encode == 'none' else unknown,
        'sentinelLabel': -1 if unknown == 'sentinel' and encode == 'label' else None,
    }
    branch['impute'] = {'op': impute, 'constant': None,
                        'allMissing': all_missing if impute == 'mode' else None}
    return recipe


TEXT_SCHEMA = [{'id': 'x0', 'dtype': 'utf8'}]


def fixed_text(values, **kwargs):
    spec = fixed_recipe(**kwargs)
    spec['columns'][0]['categorical']['encode']['categories'] = [
        {'t': 'str', 'v': value} for value in values]
    return spec


def test_fixed_text_mode_ties_ignore_unknowns_and_preserve_unobserved():
    spec = fixed_text(['', 'East', 'é', '東京', '😀'])
    with tranfi.TransformRecipe.from_json(json.dumps(spec)) as recipe, recipe.analyzer(TEXT_SCHEMA) as analyzer:
        fingerprint = recipe.sha256(TEXT_SCHEMA)
        analyzer.push({'rows': 4, 'columns': [{'data': ['東京', 'X', 'é', 'X']}]})
        plan = analyzer.finalize()
    with plan:
        blob = plan.to_bytes()
        with tranfi.TransformPlan.from_bytes(blob) as restored:
            for p in (plan, restored):
                assert p.recipe_sha256() == fingerprint
                assert p.to_bytes() == blob
                with p.apply(TEXT_SCHEMA) as apply:
                    result = apply.run({'rows': 6, 'columns': [{
                        'data': ['East', '東京', '😀', 'e\u0301', '', None], 'validity': b'\x1f'}]})
                    assert list(result.data) == [1, 3, 4, -1, 0, 2]


@pytest.mark.parametrize('op,unknown,expected,indices,indptr', [
    ('onehot', 'other', [0, 1, 0, 1, 0, 0, 0, 0, 1], [1, 0, 2], [0, 1, 2, 3]),
    ('onehot_binary', 'all_zero', [-1, 1, 0], [0, 0], [0, 1, 2, 2]),
])
def test_fixed_text_without_training(op, unknown, expected, indices, indptr):
    spec = fixed_text(['\ue000', '😀'], encode=op, unknown=unknown, impute='none')
    with tranfi.TransformRecipe.from_json(json.dumps(spec)) as recipe, recipe.analyzer(TEXT_SCHEMA) as analyzer:
        with analyzer.finalize() as plan:
            blob = plan.to_bytes()
    with tranfi.TransformPlan.from_bytes(blob) as restored, restored.apply(TEXT_SCHEMA) as apply:
        table = {'rows': 3, 'columns': [{'data': ['😀', '\ue000', 'unknown']}]}
        assert list(apply.run(table).data) == expected
        csr = apply.run_csr(table)
        assert list(csr.indices) == indices
        assert list(csr.indptr) == indptr
        assert list(csr.data) == [v for v in expected if v]


@pytest.mark.parametrize('values', [['', '東京'], ['東京']])
def test_fixed_text_zero_fallback_requires_empty_string(values):
    spec = fixed_text(values, all_missing='zero')
    with tranfi.TransformRecipe.from_json(json.dumps(spec)) as recipe, recipe.analyzer(TEXT_SCHEMA) as analyzer:
        analyzer.push({'rows': 1, 'columns': [{'data': ['unknown']}]})
        if '' not in values:
            with pytest.raises(tranfi.TranfiTransformError) as error:
                analyzer.finalize()
            assert error.value.code == 103
        else:
            with analyzer.finalize() as plan, plan.apply(TEXT_SCHEMA) as apply:
                result = apply.run({'rows': 2, 'columns': [{'data': [None, 'unknown'], 'validity': b'\x02'}]})
                assert list(result.data) == [0, -1]


@pytest.mark.parametrize('values', [['😀', '\ue000'], ['x', 'x'], ['a\0b'], ['x', 1]])
def test_fixed_text_rejects_invalid_entries(values):
    with pytest.raises(tranfi.TranfiTransformError) as error:
        tranfi.TransformRecipe.from_json(json.dumps(fixed_text(values)))
    assert error.value.code == 101


def test_fixed_text_schema_and_limits():
    spec = fixed_text(['abc', '東京'], unknown='error')
    with tranfi.TransformRecipe.from_json(json.dumps(spec)) as recipe:
        with pytest.raises(tranfi.TranfiTransformError) as error:
            recipe.analyzer(SCHEMA64)
        assert error.value.code == 102
        with pytest.raises(tranfi.TranfiTransformError) as error:
            recipe.analyzer(TEXT_SCHEMA, limits=tranfi.TransformLimits(max_string_bytes=5))
        assert error.value.code == 104
        with recipe.analyzer(TEXT_SCHEMA) as analyzer:
            with pytest.raises(tranfi.TranfiTransformError) as error:
                analyzer.push({'rows': 1, 'columns': [{'data': ['x']}]})
            assert error.value.code == 108


def test_fixed_dictionary_preserves_unobserved_categories():
    with tranfi.TransformRecipe.from_json(json.dumps(fixed_recipe())) as recipe:
        with recipe.analyzer(SCHEMA64) as analyzer:
            analyzer.push({'rows': 4, 'columns': [array('d', [2, 2, 99, 5])]})
            with analyzer.finalize() as plan:
                data = plan.to_bytes()
                with tranfi.TransformPlan.from_bytes(data) as restored:
                    assert restored.to_bytes() == data
                    with restored.apply(SCHEMA64) as apply:
                        result = apply.run({'rows': 5, 'columns': [array('d', [0, 2, 5, 99, math.nan])]})
                        assert list(result.data) == [0, 1, 2, -1, 1]


@pytest.mark.parametrize('dtype,schema,typecode', [('f64', SCHEMA64, 'd'), ('f32', SCHEMA32, 'f')])
@pytest.mark.parametrize('unknown,width', [('all_zero', 3), ('other', 4)])
def test_fixed_onehot_without_training(dtype, schema, typecode, unknown, width):
    spec = fixed_recipe(encode='onehot', impute='none', unknown=unknown, dtype=dtype)
    with tranfi.TransformRecipe.from_json(json.dumps(spec)) as recipe:
        with recipe.analyzer(schema) as analyzer, analyzer.finalize() as plan:
            with tranfi.TransformPlan.from_bytes(plan.to_bytes()) as restored, restored.apply(schema) as apply:
                result = apply.run(make_table([0, 2, 5, 99, math.nan], typecode))
                expected = [1, 0, 0] + ([0] if width == 4 else [])
                expected += [0, 1, 0] + ([0] if width == 4 else [])
                expected += [0, 0, 1] + ([0] if width == 4 else [])
                expected += [0, 0, 0] + ([1] if width == 4 else [])
                expected += [0, 0, 0] + ([1] if width == 4 else [])
                assert list(result.data) == expected


@pytest.mark.parametrize('values', [(), (2, 0), (0, 0), (-0.0, 2), (math.inf,), (math.nan,)])
def test_fixed_dictionary_rejects_noncanonical_values(values):
    with pytest.raises(tranfi.TranfiTransformError) as error:
        tranfi.TransformRecipe.from_json(json.dumps(fixed_recipe(values)))
    assert error.value.code == 101


@pytest.mark.parametrize('values,policy,expected', [((0, 2), 'zero', 0), ((2, 5), 'zero', None), ((0, 2), 'error', None)])
def test_fixed_mode_unknown_only_fallback(values, policy, expected):
    with tranfi.TransformRecipe.from_json(json.dumps(fixed_recipe(values, all_missing=policy))) as recipe:
        with recipe.analyzer(SCHEMA64) as analyzer:
            analyzer.push(make_table([99, math.nan]))
            if expected is None:
                with pytest.raises(tranfi.TranfiTransformError) as error:
                    analyzer.finalize()
                assert error.value.code == 103
            else:
                with analyzer.finalize() as plan, plan.apply(SCHEMA64) as apply:
                    assert list(apply.run(make_table([math.nan, 99])).data) == [expected, -1]


def test_fixed_unknown_error_is_terminal_and_dtype_must_match():
    with tranfi.TransformRecipe.from_json(json.dumps(fixed_recipe(unknown='error'))) as recipe:
        with pytest.raises(tranfi.TranfiTransformError) as error:
            recipe.analyzer(SCHEMA32)
        assert error.value.code == 102
        with recipe.analyzer(SCHEMA64) as analyzer:
            with pytest.raises(tranfi.TranfiTransformError) as error:
                analyzer.push(make_table([2, 99]))
            assert error.value.code == 108
            with pytest.raises(tranfi.TranfiTransformError) as error:
                analyzer.finalize()
            assert error.value.code == 112


def test_fixed_category_limits_include_unobserved_and_multiple_columns():
    spec = fixed_recipe()
    for limit in ('max_categories_per_column', 'max_total_categories'):
        with pytest.raises(tranfi.TranfiTransformError) as error:
            tranfi.TransformRecipe.from_json(json.dumps(spec), limits=tranfi.TransformLimits(**{limit: 2}))
        assert error.value.code == 104
        with tranfi.TransformRecipe.from_json(json.dumps(spec)) as recipe:
            with pytest.raises(tranfi.TranfiTransformError) as error:
                recipe.analyzer(SCHEMA64, limits=tranfi.TransformLimits(**{limit: 2}))
            assert error.value.code == 104
    spec['columns'].append(json.loads(json.dumps(spec['columns'][0])))
    spec['columns'][1]['sourceId'] = 'x1'
    with pytest.raises(tranfi.TranfiTransformError) as error:
        tranfi.TransformRecipe.from_json(json.dumps(spec), limits=tranfi.TransformLimits(max_total_categories=5))
    assert error.value.code == 104


@pytest.mark.parametrize('spec,schema,table,replacement', [
    (fixed_recipe(), SCHEMA64, make_table([2, 2]), double_bits(6)),
    (fixed_text(['a', 'b', 'c']), TEXT_SCHEMA, {'rows': 1, 'columns': [{'data': ['b']}]}, 'd'),
])
def test_fixed_import_rejects_self_consistent_dictionary_substitution(spec, schema, table, replacement):
    import hashlib
    with tranfi.TransformRecipe.from_json(json.dumps(spec)) as recipe:
        with recipe.analyzer(schema) as analyzer:
            analyzer.push(table)
            with analyzer.finalize() as plan:
                original = plan.to_bytes()
    payload = json.loads(original[52:])
    payload['steps'][0]['categorical']['categories'][2]['v'] = replacement
    encoded = json.dumps(payload, sort_keys=True, separators=(',', ':')).encode()
    corrupt = original[:12] + struct.pack('<Q', len(encoded)) + hashlib.sha256(encoded).digest() + encoded
    with pytest.raises(tranfi.TranfiTransformError) as error:
        tranfi.TransformPlan.from_bytes(corrupt)
    assert error.value.code == 106


@pytest.mark.parametrize('mutation', ['mixed_dtype', 'infer', 'sentinel_collision'])
def test_fixed_dictionary_rejects_conflicting_contracts(mutation):
    spec = fixed_recipe()
    if mutation == 'mixed_dtype':
        spec['columns'][0]['categorical']['encode']['categories'][1] = {'t': 'f32', 'v': '40000000'}
    elif mutation == 'infer':
        inferred = json.loads(recipe_text('infer_two_categories'))
        inferred['columns'][0]['categorical']['encode']['categories'] = spec['columns'][0]['categorical']['encode']['categories']
        spec = inferred
    else:
        spec['columns'][0]['categorical']['encode']['sentinelLabel'] = 2
    with pytest.raises(tranfi.TranfiTransformError) as error:
        with tranfi.TransformRecipe.from_json(json.dumps(spec)) as recipe:
            with recipe.analyzer(SCHEMA64) as analyzer:
                analyzer.push(make_table([0, 0]))
                with analyzer.finalize():
                    pass
    assert error.value.code == 101


def test_recipe_fingerprint_before_fit():
    schema = [dict(SCHEMA64[0], name='都市\ncafé\t🌆')]
    with tranfi.TransformRecipe.from_json(recipe_text('numeric_none_none')) as recipe:
        fingerprint = recipe.sha256(schema)
        assert fingerprint != recipe.sha256(SCHEMA64)
        with recipe.analyzer(schema) as analyzer:
            analyzer.push(make_table([1., 2.]))
            with analyzer.finalize() as plan:
                assert fingerprint == plan.recipe_sha256()
        with pytest.raises(tranfi.TranfiTransformError):
            recipe.sha256(schema, limits=tranfi.TransformLimits(max_allocations_per_session=9))


def standard_reference(values, ddof=0, probe=None):
    # Subtract with rational arithmetic before rounding. NumPy's ordinary
    # float64 mean also rounds away the midpoint of adjacent large values.
    from decimal import Decimal, localcontext

    observed = [Fraction(x) for x in values if not math.isnan(x)]
    fill = Fraction(float(sum(observed) / len(observed)))
    logical = [fill if math.isnan(x) else Fraction(x) for x in values]
    center = sum(logical) / len(logical)
    offsets = [x - center for x in logical]
    variance = sum(x*x for x in offsets) / (len(logical) - ddof)
    if probe is not None:
        offsets = [(fill if math.isnan(x) else Fraction(x)) - center for x in probe]
    if not variance:
        return list(map(float, offsets))
    with localcontext() as ctx:
        ctx.prec = 100
        scale = (Decimal(variance.numerator) / Decimal(variance.denominator)).sqrt()
        return [float(Decimal(x.numerator) / Decimal(x.denominator) / scale)
                for x in offsets]


def check_standard_output(plan, values, ddof, probe=None):
    expected = standard_reference(values, ddof, probe)
    with plan.apply(SCHEMA64) as apply:
        data = make_table(values if probe is None else probe)
        dense = list(apply.run(data).data)
        assert dense == pytest.approx(expected, rel=2e-14, abs=0)
        csr = apply.run_csr(data)
        assert [csr.data[start] if start != end else 0.
                for start, end in zip(csr.indptr, csr.indptr[1:])] == dense


@pytest.mark.parametrize('ddof', [0, 1])
@pytest.mark.parametrize('start', [1e16, -1e16, 2.**900, -2.**-960, 0., 1e-310])
def test_standard_adjacent_values(start, ddof):
    config = json.loads(recipe_text('numeric_mean_standard'))
    config['columns'][0]['numeric']['normalize']['ddof'] = ddof
    other = math.nextafter(start, math.inf)
    with tranfi.TransformRecipe.from_json(json.dumps(config)) as recipe:
        for values in ([start, other], [other, start], [start, other, math.nan]):
            blobs = []
            for chunk in (1, len(values)):
                with recipe.analyzer(SCHEMA64) as analyzer:
                    for i in range(0, len(values), chunk):
                        analyzer.push(make_table(values[i:i+chunk]))
                    with analyzer.finalize() as plan:
                        check_standard_output(plan, values, ddof)
                        blobs.append(plan.to_bytes())
            assert blobs[0] == blobs[1]
            with tranfi.TransformPlan.from_bytes(blobs[0]) as plan:
                assert plan.to_bytes() == blobs[0]
                check_standard_output(plan, values, ddof)


@pytest.mark.parametrize('ddof', [0, 1])
def test_standard_train_and_holdout(ddof):
    config = json.loads(recipe_text('numeric_mean_standard'))
    config['columns'][0]['numeric']['normalize']['ddof'] = ddof
    cases = [[-sys.float_info.max, sys.float_info.max], [1e16, 1e16+2]]
    for power in (-1074, -1022, -980, -520, 0, 53, 900, 1022):
        x = math.ldexp(1., power)
        cases.append([x + k * math.ulp(x) for k in (3, -7, 0, 1, 0, 6)] + [math.nan])
    with tranfi.TransformRecipe.from_json(json.dumps(config)) as recipe:
        for values in cases:
            with recipe.analyzer(SCHEMA64) as analyzer:
                analyzer.push(make_table(values))
                with analyzer.finalize() as plan:
                    blob = plan.to_bytes()
            with tranfi.TransformPlan.from_bytes(blob) as plan:
                check_standard_output(plan, values, ddof)
                probe = [math.nan, math.nextafter(values[0], 0.)]
                check_standard_output(plan, values, ddof, probe)


def test_standard_validates_center_state():
    import hashlib
    config = json.loads(recipe_text('numeric_mean_standard'))
    with tranfi.TransformRecipe.from_json(json.dumps(config)) as recipe:
        with recipe.analyzer(SCHEMA64) as analyzer:
            analyzer.push(make_table([1e16, 1e16+2]))
            with analyzer.finalize() as plan:
                blob = plan.to_bytes()
    assert int.from_bytes(blob[4:6], 'little') == 2
    with pytest.raises(tranfi.TranfiTransformError) as error:
        tranfi.TransformPlan.from_bytes(blob[:4] + b'\x01\x00' + blob[6:])
    assert error.value.code == 105
    for key, invalid in [('locationResidual', None), ('locationResidual', {'t': 'f64', 'v': double_bits(4)}),
                         ('scaleExponent', -2000), ('scaleExponent', 1.5)]:
        obj = json.loads(blob[52:])
        step = obj['steps'][0]
        norm = step['numeric']['normalize']
        assert norm['locationResidual']['v'] == double_bits(1)
        if invalid is None:
            del norm[key]
        else:
            norm[key] = invalid
        payload = json.dumps(obj, sort_keys=True, separators=(',', ':')).encode()
        corrupt = blob[:12] + struct.pack('<Q', len(payload)) + hashlib.sha256(payload).digest() + payload
        with pytest.raises(tranfi.TranfiTransformError) as error:
            tranfi.TransformPlan.from_bytes(corrupt)
        assert error.value.code == 106


def test_standard_extreme_apply():
    config = json.loads(recipe_text('numeric_mean_standard'))
    with tranfi.TransformRecipe.from_json(json.dumps(config)) as recipe:
        with recipe.analyzer(SCHEMA64) as analyzer:
            analyzer.push(make_table([-1.5e308, -5e307]))
            with analyzer.finalize() as plan:
                with plan.apply(SCHEMA64) as apply:
                    probe = make_table([1e308])
                    assert list(apply.run(probe).data) == pytest.approx([4.])
                    assert list(apply.run_csr(probe).data) == pytest.approx([4.])


@pytest.mark.parametrize('values,mean,scale', [
    ([1e16, 1e16+2, math.nan], 1e16, math.sqrt(8/9)),
    ([1e16, 1., -1e16, math.nan], 1/3, math.sqrt(5e31)),
    ([2**52+i for i in range(5)], 2**52+2, math.sqrt(2)),
    ([-1e308, 0., 1e308], 0., math.sqrt(2/3)*1e308),
    ([-1e-280, 0., 1e-280], 0., math.sqrt(2/3)*1e-280),
])
def test_standard_coefficients_and_outputs(values, mean, scale):
    config = json.loads(recipe_text('numeric_mean_standard'))
    with tranfi.TransformRecipe.from_json(json.dumps(config)) as recipe:
        fingerprint = recipe.sha256(SCHEMA64)
        blobs = []
        for batch in (1, len(values)):
            with recipe.analyzer(SCHEMA64) as analyzer:
                for i in range(0, len(values), batch):
                    analyzer.push(make_table(values[i:i+batch]))
                with analyzer.finalize() as plan:
                    blobs.append(plan.to_bytes())
        assert blobs[0] == blobs[1]
    with tranfi.TransformPlan.from_bytes(blobs[0]) as plan:
        assert plan.to_bytes() == blobs[0]
        assert plan.recipe_sha256() == fingerprint
        payload = json.loads(blobs[0][52:])
        assert payload['recipe'] == config
        state = payload['steps'][0]['numeric']
        assert double_from_bits(state['impute']['value']['v']) == mean
        assert double_from_bits(state['normalize']['location']['v']) == mean
        assert double_from_bits(state['normalize']['scale']['v']) == \
            pytest.approx(scale, rel=1e-14, abs=0)
        check_standard_output(plan, values, 0)
        check_standard_output(plan, values, 0, [math.nan])


def test_robust_constant_zero_keeps_canonical_scale():
    config = json.loads(recipe_text('numeric_median_zero_none'))
    config['columns'][0]['numeric']['normalize']['op'] = 'robust'
    with tranfi.TransformRecipe.from_json(json.dumps(config)) as recipe:
        with recipe.analyzer(SCHEMA64) as analyzer:
            analyzer.push(make_table([0., 0.]))
            with analyzer.finalize() as plan:
                state = json.loads(plan.to_bytes()[52:])['steps'][0]['numeric']
                assert state['normalize']['scale']['v'] == '0000000000000000'


@pytest.mark.parametrize('op', ['robust', 'robust_smooth'])
def test_robust_center_canonical_zero(op):
    config = json.loads(recipe_text('numeric_median_zero_none'))
    config['columns'][0]['numeric']['normalize']['op'] = op
    values = [5., -1., 1., -1., 0., -0., -1., 1., -1.]
    with tranfi.TransformRecipe.from_json(json.dumps(config)) as recipe:
        for rows in (values, values[::-1], [-0.]):
            with recipe.analyzer(SCHEMA64) as analyzer:
                analyzer.push(make_table(rows))
                with analyzer.finalize() as plan:
                    state = json.loads(plan.to_bytes()[52:])['steps'][0]['numeric']
                    assert state['normalize']['location']['v'] == '0000000000000000'


@pytest.mark.parametrize('impute', ['median', 'mean', 'zero', 'constant'])
def test_robust_quartiles_with_missing_values(impute):
    import numpy as np
    config = json.loads(recipe_text('numeric_median_zero_none'))
    numeric = config['columns'][0]['numeric']
    numeric['normalize']['op'] = 'robust'
    numeric['impute'] = dict(op=impute, allMissing='zero' if impute in ('median', 'mean') else None,
                             constant={'t': 'f64', 'v': '3ff8000000000000'} if impute == 'constant' else None)
    with tranfi.TransformRecipe.from_json(json.dumps(config)) as recipe:
        for n in (1, 2, 7, 28, 16385):
            values = np.arange(n, dtype=float) % 31 - 11
            fill = dict(median=np.median(values), mean=values.mean(), zero=0., constant=1.5)[impute]
            for missing in (1, n // 2, 2 * n):
                logical = np.append(values, np.full(missing, fill))
                q1, center, q3 = np.quantile(logical, [.25, .5, .75])
                scale = (q3 - q1) or np.ptp(logical) / 2
                with recipe.analyzer(SCHEMA64) as analyzer:
                    analyzer.push(make_table(values))
                    if missing:
                        analyzer.push(make_table([math.nan] * missing))
                    with analyzer.finalize() as plan, plan.apply(SCHEMA64) as apply:
                        probe = np.array([-2., 3., 77., fill])
                        expected = (probe - center) / scale if scale else np.zeros_like(probe)
                        actual = apply.run(make_table([-2., 3., 77., math.nan]))
                        np.testing.assert_allclose(list(actual.data), expected, rtol=1e-13, atol=1e-13)


def test_robust_extreme_values():
    unit = math.ulp(0.)
    # Quartiles 1.75, 2.5 and 3.5 in units of the smallest subnormal
    # round to 2, 2 and 4 under round-to-nearest-even.
    tiny = [n * unit for n in [1, 2, 3, 5]]
    for op, train, probe, expected in [
        ('robust', tiny, [unit, 3 * unit, 5 * unit], [-.5, .5, 1.5]),
        ('robust_smooth', [0., 1e-40, 2e-40], [-1e300, 1e300], [-3., 3.]),
    ]:
        config = json.loads(recipe_text('numeric_median_zero_none'))
        config['columns'][0]['numeric']['normalize']['op'] = op
        with tranfi.TransformRecipe.from_json(json.dumps(config)) as recipe:
            with recipe.analyzer(SCHEMA64) as analyzer:
                analyzer.push(make_table(train))
                with analyzer.finalize() as plan:
                    saved = plan.to_bytes()
        with tranfi.TransformPlan.from_bytes(saved) as plan, plan.apply(SCHEMA64) as apply:
            assert list(apply.run(make_table(probe)).data) == expected
            assert list(apply.run_csr(make_table(probe)).data) == expected
            with pytest.raises(tranfi.TranfiTransformError, match='infinite apply input'):
                apply.run(make_table([math.inf]))


@pytest.mark.parametrize('unit', [1., 1e-30, 1e-40])
def test_robust_scale_invariance(unit):
    config = json.loads(recipe_text('numeric_median_zero_none'))
    config['columns'][0]['numeric']['normalize']['op'] = 'robust'
    values = make_table([0., unit, 2 * unit])
    with tranfi.TransformRecipe.from_json(json.dumps(config)) as recipe:
        with recipe.analyzer(SCHEMA64) as analyzer:
            analyzer.push(values)
            with analyzer.finalize() as plan:
                with plan.apply(SCHEMA64) as apply:
                    assert list(apply.run(values).data) == pytest.approx([-1., 0., 1.])


@pytest.mark.parametrize('op', ['robust', 'robust_smooth'])
@pytest.mark.parametrize('values', [[0., 1., 2., 3., 100.], [0., 0., 0., 0., 10.], [7., 7., 7.], [1., float('nan'), 3., 9.]])
def test_robust_scaling_reference_and_roundtrip(op, values):
    import numpy as np
    config = json.loads(recipe_text('numeric_median_zero_none'))
    config['columns'][0]['numeric']['normalize']['op'] = op
    finite = np.asarray(values)[np.isfinite(values)]
    imputed = np.where(np.isfinite(values), values, np.median(finite))
    median = np.median(imputed)
    scale = np.quantile(imputed, .75) - np.quantile(imputed, .25)
    if scale == 0:
        scale = .5 * (max(imputed) - min(imputed))
    probe = np.asarray([-10., 0., 2., 7., 100., 1e100])
    expected = (probe - median) / scale if scale else np.zeros_like(probe)
    if op == 'robust_smooth':
        expected /= np.sqrt(1 + (expected / 3) ** 2)
    with tranfi.TransformRecipe.from_json(json.dumps(config)) as recipe:
        with recipe.analyzer(SCHEMA64) as analyzer:
            for v in values:
                analyzer.push(make_table([v]))
            with analyzer.finalize() as plan:
                with plan.apply(SCHEMA64) as apply:
                    np.testing.assert_allclose(list(apply.run(make_table(probe)).data), expected, rtol=1e-14, atol=1e-14)
                blob = plan.to_bytes()
                with tranfi.TransformPlan.from_bytes(blob) as restored:
                    assert restored.to_bytes() == blob
                    with restored.apply(SCHEMA64) as apply:
                        np.testing.assert_allclose(list(apply.run(make_table(probe)).data), expected, rtol=1e-14, atol=1e-14)


@pytest.mark.parametrize('values,expected', [([1., 2.], [1., -1., 0., 0.]), ([1., 2., 3.], [1., 0., 0., 0., 1., 0., 0., 0., 0., 0., 0., 0.])])
def test_onehot_binary_encoding(values, expected):
    config = json.loads(recipe_text('categorical_none_onehot_all_zero'))
    config['columns'][0]['categorical']['encode']['op'] = 'onehot_binary'
    with tranfi.TransformRecipe.from_json(json.dumps(config)) as recipe:
        with recipe.analyzer(SCHEMA64) as analyzer:
            analyzer.push(make_table(values))
            with analyzer.finalize() as plan:
                with tranfi.TransformPlan.from_bytes(plan.to_bytes()) as restored:
                    for p in [plan, restored]:
                        with p.apply(SCHEMA64) as apply:
                            assert list(apply.run(make_table([1., 2., 9., float('nan')])).data) == expected
