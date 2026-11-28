"""Sparse and dense application of identical portable plans."""

from array import array
import json
import math
from pathlib import Path

import pytest
from tranfi import TransformRecipe, TransformPlan, TransformLimits, TranfiTransformError

VECTORS = json.loads((Path(__file__).parent / 'vectors/prepared_transform_v1.json').read_text())


def table(values):
    return dict(rows=len(values), columns=[dict(data=values)])


def expand(csr):
    result = array('d', [0.]) * (csr.rows * csr.columns)
    assert csr.indptr[0] == 0 and csr.indptr[-1] == len(csr.data)
    for row in range(csr.rows):
        previous = -1
        for i in range(csr.indptr[row], csr.indptr[row + 1]):
            column = csr.indices[i]
            assert previous < column < csr.columns
            previous = column
            result[row * csr.columns + column] = csr.data[i]
    return result


@pytest.mark.parametrize('name', [
    'numeric_none_none', 'numeric_mean_standard', 'numeric_median_none', 'numeric_zero_minmax',
    'categorical_mode_none', 'categorical_mode_label_sentinel', 'categorical_mode_label_other',
    'categorical_mode_onehot_error', 'categorical_mode_onehot_all_zero', 'categorical_mode_onehot_other',
    'categorical_none_none', 'categorical_none_label_error', 'categorical_none_label_sentinel',
    'categorical_none_onehot_error', 'categorical_none_onehot_all_zero', 'categorical_none_onehot_other',
    'infer_two_categories', 'infer_two_categories_onehot_all_zero',
])
def test_sparse_matches_dense_plan(name):
    schema = [dict(id='x0', dtype='float64')]
    values = array('d', [-1, 0, 1, 1, 0, -1])
    with TransformRecipe.from_json(json.dumps(VECTORS['recipes'][name])) as recipe:
        with recipe.analyzer(schema) as analyzer:
            analyzer.push(table(values))
            with analyzer.finalize() as plan:
                saved = plan.to_bytes()
    with TransformPlan.from_bytes(saved) as plan:
        with plan.apply(schema) as apply:
            assert expand(apply.run_csr(table(values))).tobytes() == apply.run(table(values)).data.tobytes()
            assert plan.to_bytes() == saved


def test_sparse_high_cardinality_budget_and_unknowns():
    schema = [dict(id='x0', dtype='utf8')]
    values = [str(i % 1024) for i in range(2048)]
    with TransformRecipe.from_json(json.dumps(VECTORS['recipes']['categorical_none_onehot_all_zero'])) as recipe:
        with recipe.analyzer(schema) as analyzer:
            analyzer.push(table(values))
            with analyzer.finalize() as plan:
                with plan.apply(schema, limits=TransformLimits(max_allocation_bytes=65536)) as apply:
                    result = apply.run_csr(table(values))
                    assert result.rows == 2048 and result.columns == 1024
                    assert len(result.data) == 2048
                    assert sum(len(a) * a.itemsize for a in (result.data, result.indices, result.indptr)) == 32772
                    assert list(apply.run_csr(table(['absent'])).indptr) == [0, 0]
                    with pytest.raises(TranfiTransformError) as error:
                        apply.run(table(values))
                    assert error.value.code == 104


def test_sparse_signed_zero_nan_and_empty():
    schema = [dict(id='x0', dtype='float64')]
    values = array('d', [0, -0., math.nan, 3])
    with TransformRecipe.from_json(json.dumps(VECTORS['recipes']['numeric_none_none'])) as recipe:
        with recipe.analyzer(schema) as analyzer:
            analyzer.push(table(values))
            with analyzer.finalize() as plan:
                with plan.apply(schema) as apply:
                    result = apply.run_csr(table(values))
                    assert len(result.data) == 3
                    assert expand(result).tobytes() == apply.run(table(values)).data.tobytes()
                    assert list(apply.run_csr(table(array('d'))).indptr) == [0]
