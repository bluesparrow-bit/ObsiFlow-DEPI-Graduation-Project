"""Orchestration interface for the six data-quality rule families.

[DQ] Implement ``validate_batch`` as a pure function: it takes a dataframe, a
validated rule configuration, and a collection of reference keys, then returns a
deterministic valid/invalid split.  Database access belongs in callers so every
rule stays unit-testable.
"""

from collections import defaultdict
from collections.abc import Collection

import pandas as pd

from config.settings import DQConfig
from etl.contracts import (
    BatchValidationResult,
    RejectedRow,
    RuleFamily,
    Violation,
)
from validation.rules import (
    check_ranges,
    check_referential,
    check_row_count,
    check_schema,
    find_duplicates,
    find_null_violations,
)


def validate_batch(
    frame: pd.DataFrame,
    config: DQConfig,
    reference_ids: Collection[str],
    source_file: str = "<memory>",
) -> BatchValidationResult:
    """Evaluate the six rule families and split valid from invalid rows.

    Policy summary:
    * Missing required columns and out-of-bounds row counts are blocking.
    * A row with any violation is quarantined; all other rows remain loadable.
    * The rejection-rate threshold is alert-only, not a load gate.
    """

    total_rows = len(frame)
    raw_rows = frame.to_dict("records")

    working_frame = frame.rename(columns=lambda col: str(col).strip()).copy()

    schema_result = check_schema(
        frame=working_frame,
        required_columns=config.schema_rules.required_columns,
        allowed_values=config.schema_rules.allowed_values,
        mandatory_fields=config.fields.mandatory,
    )

    row_count_violations = check_row_count(
        total_rows=total_rows, min_rows=config.batch.min_rows, max_rows=config.batch.max_rows
    )
    if not config.batch.fail_on_row_count_violation:
        row_count_violations = [
            violation.model_copy(update={"blocking": False}) for violation in row_count_violations
        ]

    batch_violations = [
        *schema_result.batch_violations,
        *row_count_violations,
    ]

    # Batch-level findings are already collected in batch_violations.
    # This section creates a separate place for findings tied to specific rows.

    violations_by_row: defaultdict[int, list[Violation]] = defaultdict(list)

    def add_row_violations(violations: list[Violation]) -> None:
        for violation in violations:
            if violation.row_number is None:
                raise ValueError("Row-level violations must include a row number")
            violations_by_row[violation.row_number].append(violation)

    add_row_violations(schema_result.row_violations)

    missing_required_columns = any(
        violation.family is RuleFamily.SCHEMA and violation.blocking
        for violation in schema_result.batch_violations
    )

    if missing_required_columns:
        for batch_violation in schema_result.batch_violations:
            if batch_violation.family is RuleFamily.SCHEMA and batch_violation.blocking:
                for position in range(total_rows):
                    add_row_violations(
                        [
                            Violation(
                                family=RuleFamily.SCHEMA,
                                message=batch_violation.message,
                                row_number=position + 2,
                            )
                        ]
                    )
    else:
        row_level_results = (
            find_null_violations(frame=working_frame, mandatory_fields=config.fields.mandatory),
            find_duplicates(
                frame=working_frame,
                key_column=config.batch.duplicate_key,
                policy=config.batch.duplicate_policy,
            ),
            check_ranges(
                frame=working_frame,
                amount_min=config.fields.amount.min,
                amount_max=config.fields.amount.max,
                date_min=config.fields.date.min,
                date_max=config.fields.date.max,
            ),
            check_referential(
                frame=working_frame,
                foreign_key=config.referential.foreign_key,
                valid_keys=reference_ids,
            ),
        )

        for violations in row_level_results:
            add_row_violations(violations)

    rejected_rows: list[RejectedRow] = []
    for row_number in sorted(violations_by_row):
        position = row_number - 2
        raw_transaction_id = working_frame.iloc[position].get("transaction_id")
        transaction_id = (
            None if pd.isna(raw_transaction_id) else str(raw_transaction_id).strip() or None
        )

        rejected_rows.append(
            RejectedRow(
                row_number=row_number,
                transaction_id=transaction_id,
                raw=raw_rows[position],
                violations=violations_by_row[row_number],
            )
        )

    valid_records = [
        record
        for row_number, record in schema_result.parsed_rows.items()
        if row_number not in violations_by_row
    ]

    failures_by_family = {family.value: 0 for family in RuleFamily}

    for violation in batch_violations:
        if violation.family is RuleFamily.SCHEMA and not violation.blocking:
            continue
        failures_by_family[violation.family.value] += 1

    for row_violations in violations_by_row.values():
        for violation in row_violations:
            failures_by_family[violation.family.value] += 1

    rejection_rate = len(rejected_rows) / total_rows if total_rows else 0.0

    return BatchValidationResult(
        source_file=source_file,
        total_rows=total_rows,
        valid_records=valid_records,
        rejected_rows=rejected_rows,
        batch_violations=batch_violations,
        failures_by_family=failures_by_family,
        rejection_rate=rejection_rate,
        is_blocking=any(v.blocking for v in batch_violations),
        rejection_threshold_exceeded=(rejection_rate > config.batch.max_rejection_rate),
    )
