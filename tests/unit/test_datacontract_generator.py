import datetime
import json
import logging
import os
from pathlib import Path
import tempfile
from unittest.mock import Mock

import pytest
import pyspark.sql.functions as F
import yaml
from datacontract.data_contract import DataContract
from datacontract.lint.resolve import resolve_data_contract
from open_data_contract_standard.model import OpenDataContractStandard

from databricks.sdk.errors import NotFound
import databricks.labs.dqx.profiler.generator as generator_module
from databricks.labs.dqx.check_funcs import make_condition, register_rule
from databricks.labs.dqx.checks_semantic_validator import ChecksSemanticValidationMode
from databricks.labs.dqx.datacontract import DEFAULT_SEVERITY_TO_CRITICALITY
import databricks.labs.dqx.datacontract.contract_rules_generator as contract_rules_generator_module
from databricks.labs.dqx.datacontract.contract_rules_generator import DataContractRulesGenerator
from databricks.labs.dqx.engine import DQEngine
from databricks.labs.dqx.errors import (
    InvalidPhysicalTypeError,
    ODCSContractError,
    ParameterError,
    MissingParameterError,
)
from databricks.labs.dqx.profiler.generator import DQGenerator
from tests.conftest import get_schema_validation_rules

# How a text timestamp column is read when its values may or may not carry an offset: one with an offset keeps it,
# one without is a wall-clock time in defaultTimezone.
_TEXT_TIMESTAMP_WITH_OFFSET = "[0-9]{2}:[0-9]{2}(:[0-9]{2}([.][0-9]+)?)?[ ]*(Z|z|[+-][0-9]{2}(:?[0-9]{2})?|[A-Za-z]+(/[A-Za-z0-9_+-]+)*([+-][0-9]{1,2}(:?[0-9]{2})?)?)[ ]*$"


def per_value_timestamp(column: str, zone: str = "UTC") -> str:
    """Return the expression the generator reads a text timestamp column with, offset or not."""
    return (
        f"CASE WHEN {column} RLIKE '{_TEXT_TIMESTAMP_WITH_OFFSET}' THEN try_cast({column} AS TIMESTAMP_LTZ) "
        f"ELSE convert_timezone('{zone}', current_timezone(), try_cast({column} AS TIMESTAMP_NTZ)) END"
    )


_RANGE_RULE_NAME_SUFFIXES = (
    "_below_minimum",
    "_above_maximum",
    "_out_of_range",
    "_at_or_below_exclusive_minimum",
    "_at_or_above_exclusive_maximum",
)


class DataContractGeneratorTestBase:
    """Base class with shared fixtures for data contract generator tests."""

    @pytest.fixture
    def sample_contract_path(self):
        """Path to sample data contract for testing."""
        tests_dir = os.path.dirname(os.path.dirname(__file__))
        return os.path.join(tests_dir, "resources", "sample_datacontract.yaml")

    def get_expected_contract_rules(self):
        """
        Expected DQX rules generated from sample data contract.
        Must match the rules generated from resources/sample_datacontract.yaml.
        """
        return [
            {
                'check': {
                    'function': 'has_valid_schema',
                    'arguments': {
                        'expected_schema': (
                            'sensor_id STRING, machine_id STRING, reading_timestamp TIMESTAMP, '
                            'calibration_date DATE, temperature_celsius DECIMAL(5,2), humidity_percentage DECIMAL(5,2), '
                            'pressure_bar DECIMAL(4,2), vibration_level INT, sensor_status STRING, alert_level STRING, '
                            'location STRING, device_model STRING, notes STRING, technician_id STRING, '
                            'is_anomaly BOOLEAN, alert_email STRING'
                        ),
                        'strict': True,
                    },
                },
                'name': 'sensor_readings_schema_validation',
                'criticality': 'error',
                'user_metadata': {
                    'contract_id': 'urn:datacontract:sensors:iot_sensor_data',
                    'contract_version': '2.1.0',
                    'odcs_version': 'v3.0.2',
                    'schema': 'sensor_readings',
                    'rule_type': 'schema_validation',
                },
            },
            {
                'check': {'function': 'is_not_null', 'arguments': {'column': 'sensor_id'}},
                'name': 'sensor_id_is_null',
                'criticality': 'error',
                'user_metadata': {
                    'contract_id': 'urn:datacontract:sensors:iot_sensor_data',
                    'contract_version': '2.1.0',
                    'odcs_version': 'v3.0.2',
                    'schema': 'sensor_readings',
                    'field': 'sensor_id',
                    'dimension': 'completeness',
                    'rule_type': 'predefined',
                },
            },
            {
                'check': {'function': 'is_unique', 'arguments': {'columns': ['sensor_id']}},
                'name': 'sensor_id_not_unique',
                'criticality': 'error',
                'user_metadata': {
                    'contract_id': 'urn:datacontract:sensors:iot_sensor_data',
                    'contract_version': '2.1.0',
                    'odcs_version': 'v3.0.2',
                    'schema': 'sensor_readings',
                    'field': 'sensor_id',
                    'dimension': 'uniqueness',
                    'rule_type': 'predefined',
                },
            },
            {
                'check': {
                    'function': 'regex_match',
                    'arguments': {'column': 'sensor_id', 'regex': '^SENSOR-[A-Z]{2}-[0-9]{4}$'},
                },
                'name': 'sensor_id_invalid_pattern',
                'criticality': 'error',
                'user_metadata': {
                    'contract_id': 'urn:datacontract:sensors:iot_sensor_data',
                    'contract_version': '2.1.0',
                    'odcs_version': 'v3.0.2',
                    'schema': 'sensor_readings',
                    'field': 'sensor_id',
                    'dimension': 'validity',
                    'rule_type': 'predefined',
                },
            },
            {
                'check': {
                    'function': 'sql_expression',
                    'arguments': {'expression': 'LENGTH(sensor_id) = 15', 'columns': ['sensor_id']},
                },
                'name': 'sensor_id_invalid_length',
                'criticality': 'error',
                'user_metadata': {
                    'contract_id': 'urn:datacontract:sensors:iot_sensor_data',
                    'contract_version': '2.1.0',
                    'odcs_version': 'v3.0.2',
                    'schema': 'sensor_readings',
                    'field': 'sensor_id',
                    'dimension': 'validity',
                    'rule_type': 'predefined',
                },
            },
            {
                'check': {'function': 'is_not_null', 'arguments': {'column': 'machine_id'}},
                'name': 'machine_id_is_null',
                'criticality': 'error',
                'user_metadata': {
                    'contract_id': 'urn:datacontract:sensors:iot_sensor_data',
                    'contract_version': '2.1.0',
                    'odcs_version': 'v3.0.2',
                    'schema': 'sensor_readings',
                    'field': 'machine_id',
                    'dimension': 'completeness',
                    'rule_type': 'predefined',
                },
            },
            {
                'check': {
                    'function': 'regex_match',
                    'arguments': {'column': 'machine_id', 'regex': '^MACHINE-[A-Z0-9]{6}$'},
                },
                'name': 'machine_id_invalid_pattern',
                'criticality': 'error',
                'user_metadata': {
                    'contract_id': 'urn:datacontract:sensors:iot_sensor_data',
                    'contract_version': '2.1.0',
                    'odcs_version': 'v3.0.2',
                    'schema': 'sensor_readings',
                    'field': 'machine_id',
                    'dimension': 'validity',
                    'rule_type': 'predefined',
                },
            },
            {
                'check': {'function': 'is_not_null', 'arguments': {'column': 'reading_timestamp'}},
                'name': 'reading_timestamp_is_null',
                'criticality': 'error',
                'user_metadata': {
                    'contract_id': 'urn:datacontract:sensors:iot_sensor_data',
                    'contract_version': '2.1.0',
                    'odcs_version': 'v3.0.2',
                    'schema': 'sensor_readings',
                    'field': 'reading_timestamp',
                    'dimension': 'completeness',
                    'rule_type': 'predefined',
                },
            },
            {
                'check': {
                    'function': 'is_valid_date',
                    'arguments': {'column': 'reading_timestamp', 'date_format': 'yyyy-MM-dd HH:mm:ss'},
                },
                'name': 'reading_timestamp_valid_date_format',
                'criticality': 'error',
                'user_metadata': {
                    'contract_id': 'urn:datacontract:sensors:iot_sensor_data',
                    'contract_version': '2.1.0',
                    'odcs_version': 'v3.0.2',
                    'schema': 'sensor_readings',
                    'field': 'reading_timestamp',
                    'dimension': 'validity',
                    'rule_type': 'predefined',
                },
            },
            {
                'check': {'function': 'is_not_null', 'arguments': {'column': 'calibration_date'}},
                'name': 'calibration_date_is_null',
                'criticality': 'error',
                'user_metadata': {
                    'contract_id': 'urn:datacontract:sensors:iot_sensor_data',
                    'contract_version': '2.1.0',
                    'odcs_version': 'v3.0.2',
                    'schema': 'sensor_readings',
                    'field': 'calibration_date',
                    'dimension': 'completeness',
                    'rule_type': 'predefined',
                },
            },
            {
                'check': {
                    'function': 'is_valid_date',
                    'arguments': {'column': 'calibration_date', 'date_format': 'yyyy-MM-dd'},
                },
                'name': 'calibration_date_valid_date_format',
                'criticality': 'error',
                'user_metadata': {
                    'contract_id': 'urn:datacontract:sensors:iot_sensor_data',
                    'contract_version': '2.1.0',
                    'odcs_version': 'v3.0.2',
                    'schema': 'sensor_readings',
                    'field': 'calibration_date',
                    'dimension': 'validity',
                    'rule_type': 'predefined',
                },
            },
            {
                'check': {'function': 'is_not_null', 'arguments': {'column': 'temperature_celsius'}},
                'name': 'temperature_celsius_is_null',
                'criticality': 'error',
                'user_metadata': {
                    'contract_id': 'urn:datacontract:sensors:iot_sensor_data',
                    'contract_version': '2.1.0',
                    'odcs_version': 'v3.0.2',
                    'schema': 'sensor_readings',
                    'field': 'temperature_celsius',
                    'dimension': 'completeness',
                    'rule_type': 'predefined',
                },
            },
            {
                'check': {
                    'function': 'is_in_range',
                    'arguments': {'column': 'temperature_celsius', 'min_limit': '-273.15', 'max_limit': '200.0'},
                },
                'name': 'temperature_celsius_out_of_range',
                'criticality': 'error',
                'user_metadata': {
                    'contract_id': 'urn:datacontract:sensors:iot_sensor_data',
                    'contract_version': '2.1.0',
                    'odcs_version': 'v3.0.2',
                    'schema': 'sensor_readings',
                    'field': 'temperature_celsius',
                    'dimension': 'validity',
                    'rule_type': 'predefined',
                },
            },
            {
                'check': {'function': 'is_not_null', 'arguments': {'column': 'humidity_percentage'}},
                'name': 'humidity_percentage_is_null',
                'criticality': 'error',
                'user_metadata': {
                    'contract_id': 'urn:datacontract:sensors:iot_sensor_data',
                    'contract_version': '2.1.0',
                    'odcs_version': 'v3.0.2',
                    'schema': 'sensor_readings',
                    'field': 'humidity_percentage',
                    'dimension': 'completeness',
                    'rule_type': 'predefined',
                },
            },
            {
                'check': {
                    'function': 'is_in_range',
                    'arguments': {'column': 'humidity_percentage', 'min_limit': '0.0', 'max_limit': '100.0'},
                },
                'name': 'humidity_percentage_out_of_range',
                'criticality': 'error',
                'user_metadata': {
                    'contract_id': 'urn:datacontract:sensors:iot_sensor_data',
                    'contract_version': '2.1.0',
                    'odcs_version': 'v3.0.2',
                    'schema': 'sensor_readings',
                    'field': 'humidity_percentage',
                    'dimension': 'validity',
                    'rule_type': 'predefined',
                },
            },
            {
                'check': {
                    'function': 'is_in_range',
                    'arguments': {'column': 'pressure_bar', 'min_limit': '0.1', 'max_limit': '10.0'},
                },
                'name': 'pressure_bar_out_of_range',
                'criticality': 'error',
                'user_metadata': {
                    'contract_id': 'urn:datacontract:sensors:iot_sensor_data',
                    'contract_version': '2.1.0',
                    'odcs_version': 'v3.0.2',
                    'schema': 'sensor_readings',
                    'field': 'pressure_bar',
                    'dimension': 'validity',
                    'rule_type': 'predefined',
                },
            },
            {
                'check': {'function': 'is_not_null', 'arguments': {'column': 'vibration_level'}},
                'name': 'vibration_level_is_null',
                'criticality': 'error',
                'user_metadata': {
                    'contract_id': 'urn:datacontract:sensors:iot_sensor_data',
                    'contract_version': '2.1.0',
                    'odcs_version': 'v3.0.2',
                    'schema': 'sensor_readings',
                    'field': 'vibration_level',
                    'dimension': 'completeness',
                    'rule_type': 'predefined',
                },
            },
            {
                'check': {
                    'function': 'is_in_range',
                    'arguments': {'column': 'vibration_level', 'min_limit': 0, 'max_limit': 10},
                },
                'name': 'vibration_level_out_of_range',
                'criticality': 'error',
                'user_metadata': {
                    'contract_id': 'urn:datacontract:sensors:iot_sensor_data',
                    'contract_version': '2.1.0',
                    'odcs_version': 'v3.0.2',
                    'schema': 'sensor_readings',
                    'field': 'vibration_level',
                    'dimension': 'validity',
                    'rule_type': 'predefined',
                },
            },
            {
                'check': {'function': 'is_not_null', 'arguments': {'column': 'sensor_status'}},
                'name': 'sensor_status_is_null',
                'criticality': 'error',
                'user_metadata': {
                    'contract_id': 'urn:datacontract:sensors:iot_sensor_data',
                    'contract_version': '2.1.0',
                    'odcs_version': 'v3.0.2',
                    'schema': 'sensor_readings',
                    'field': 'sensor_status',
                    'dimension': 'completeness',
                    'rule_type': 'predefined',
                },
            },
            {
                'check': {
                    'function': 'regex_match',
                    'arguments': {'column': 'sensor_status', 'regex': '^(active|inactive|maintenance|faulty)$'},
                },
                'name': 'sensor_status_invalid_pattern',
                'criticality': 'error',
                'user_metadata': {
                    'contract_id': 'urn:datacontract:sensors:iot_sensor_data',
                    'contract_version': '2.1.0',
                    'odcs_version': 'v3.0.2',
                    'schema': 'sensor_readings',
                    'field': 'sensor_status',
                    'dimension': 'validity',
                    'rule_type': 'predefined',
                },
            },
            {
                'check': {
                    'function': 'regex_match',
                    'arguments': {'column': 'alert_level', 'regex': '^(none|low|medium|high|critical)$'},
                },
                'name': 'alert_level_invalid_pattern',
                'criticality': 'error',
                'user_metadata': {
                    'contract_id': 'urn:datacontract:sensors:iot_sensor_data',
                    'contract_version': '2.1.0',
                    'odcs_version': 'v3.0.2',
                    'schema': 'sensor_readings',
                    'field': 'alert_level',
                    'dimension': 'validity',
                    'rule_type': 'predefined',
                },
            },
            {
                'check': {'function': 'is_not_null', 'arguments': {'column': 'location'}},
                'name': 'location_is_null',
                'criticality': 'error',
                'user_metadata': {
                    'contract_id': 'urn:datacontract:sensors:iot_sensor_data',
                    'contract_version': '2.1.0',
                    'odcs_version': 'v3.0.2',
                    'schema': 'sensor_readings',
                    'field': 'location',
                    'dimension': 'completeness',
                    'rule_type': 'predefined',
                },
            },
            {
                'check': {
                    'function': 'regex_match',
                    'arguments': {'column': 'location', 'regex': '^[A-Z]{3}-[A-Z]{2}-[0-9]{3}$'},
                },
                'name': 'location_invalid_pattern',
                'criticality': 'error',
                'user_metadata': {
                    'contract_id': 'urn:datacontract:sensors:iot_sensor_data',
                    'contract_version': '2.1.0',
                    'odcs_version': 'v3.0.2',
                    'schema': 'sensor_readings',
                    'field': 'location',
                    'dimension': 'validity',
                    'rule_type': 'predefined',
                },
            },
            {
                'check': {
                    'function': 'sql_expression',
                    'arguments': {'expression': 'LENGTH(location) = 10', 'columns': ['location']},
                },
                'name': 'location_invalid_length',
                'criticality': 'error',
                'user_metadata': {
                    'contract_id': 'urn:datacontract:sensors:iot_sensor_data',
                    'contract_version': '2.1.0',
                    'odcs_version': 'v3.0.2',
                    'schema': 'sensor_readings',
                    'field': 'location',
                    'dimension': 'validity',
                    'rule_type': 'predefined',
                },
            },
            {
                'check': {'function': 'is_not_null', 'arguments': {'column': 'device_model'}},
                'name': 'device_model_is_null',
                'criticality': 'error',
                'user_metadata': {
                    'contract_id': 'urn:datacontract:sensors:iot_sensor_data',
                    'contract_version': '2.1.0',
                    'odcs_version': 'v3.0.2',
                    'schema': 'sensor_readings',
                    'field': 'device_model',
                    'dimension': 'completeness',
                    'rule_type': 'predefined',
                },
            },
            {
                'check': {
                    'function': 'regex_match',
                    'arguments': {'column': 'device_model', 'regex': '^[A-Z]{2}[0-9]{4}-[A-Z]{1}$'},
                },
                'name': 'device_model_invalid_pattern',
                'criticality': 'error',
                'user_metadata': {
                    'contract_id': 'urn:datacontract:sensors:iot_sensor_data',
                    'contract_version': '2.1.0',
                    'odcs_version': 'v3.0.2',
                    'schema': 'sensor_readings',
                    'field': 'device_model',
                    'dimension': 'validity',
                    'rule_type': 'predefined',
                },
            },
            {
                'check': {
                    'function': 'sql_expression',
                    'arguments': {'expression': 'LENGTH(notes) <= 500', 'columns': ['notes']},
                },
                'name': 'notes_too_long',
                'criticality': 'error',
                'user_metadata': {
                    'contract_id': 'urn:datacontract:sensors:iot_sensor_data',
                    'contract_version': '2.1.0',
                    'odcs_version': 'v3.0.2',
                    'schema': 'sensor_readings',
                    'field': 'notes',
                    'dimension': 'validity',
                    'rule_type': 'predefined',
                },
            },
            {
                'check': {
                    'function': 'regex_match',
                    'arguments': {'column': 'technician_id', 'regex': '^TECH-[0-9]{5}$'},
                },
                'name': 'technician_id_invalid_pattern',
                'criticality': 'error',
                'user_metadata': {
                    'contract_id': 'urn:datacontract:sensors:iot_sensor_data',
                    'contract_version': '2.1.0',
                    'odcs_version': 'v3.0.2',
                    'schema': 'sensor_readings',
                    'field': 'technician_id',
                    'dimension': 'validity',
                    'rule_type': 'predefined',
                },
            },
            {
                'check': {
                    'function': 'regex_match',
                    'arguments': {
                        'column': 'alert_email',
                        'regex': '^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\\.[a-zA-Z]{2,}$',
                    },
                },
                'name': 'alert_email_invalid_pattern',
                'criticality': 'error',
                'user_metadata': {
                    'contract_id': 'urn:datacontract:sensors:iot_sensor_data',
                    'contract_version': '2.1.0',
                    'odcs_version': 'v3.0.2',
                    'schema': 'sensor_readings',
                    'field': 'alert_email',
                    'dimension': 'validity',
                    'rule_type': 'predefined',
                },
            },
            {
                'check': {
                    'function': 'is_not_null_and_not_empty',
                    'arguments': {'column': 'sensor_id', 'trim_strings': True},
                },
                'name': 'sensor_id_not_empty',
                'criticality': 'error',
                'user_metadata': {
                    'contract_id': 'urn:datacontract:sensors:iot_sensor_data',
                    'contract_version': '2.1.0',
                    'odcs_version': 'v3.0.2',
                    'schema': 'sensor_readings',
                    'rule_type': 'explicit',
                    'field': 'sensor_id',
                    'description': 'Sensor ID must not be empty',
                },
            },
            {
                'check': {
                    'function': 'is_valid_timestamp',
                    'arguments': {'column': 'reading_timestamp', 'timestamp_format': 'yyyy-MM-dd HH:mm:ss'},
                },
                'name': 'valid_reading_timestamp',
                'criticality': 'error',
                'user_metadata': {
                    'contract_id': 'urn:datacontract:sensors:iot_sensor_data',
                    'contract_version': '2.1.0',
                    'odcs_version': 'v3.0.2',
                    'schema': 'sensor_readings',
                    'rule_type': 'explicit',
                    'field': 'reading_timestamp',
                    'description': 'Validate reading timestamp format',
                },
            },
            {
                'check': {
                    'function': 'sql_expression',
                    'arguments': {'expression': 'calibration_date <= date(reading_timestamp)'},
                },
                'name': 'calibration_date_logical',
                'criticality': 'error',
                'user_metadata': {
                    'contract_id': 'urn:datacontract:sensors:iot_sensor_data',
                    'contract_version': '2.1.0',
                    'odcs_version': 'v3.0.2',
                    'schema': 'sensor_readings',
                    'rule_type': 'explicit',
                    'field': 'calibration_date',
                    'description': 'Calibration date must be before or equal to reading timestamp',
                },
            },
            {
                'check': {
                    'function': 'is_in_list',
                    'arguments': {
                        'column': 'sensor_status',
                        'allowed': ["'active'", "'inactive'", "'maintenance'", "'faulty'"],
                    },
                },
                'name': 'sensor_status_valid_values',
                'criticality': 'warn',
                'user_metadata': {
                    'contract_id': 'urn:datacontract:sensors:iot_sensor_data',
                    'contract_version': '2.1.0',
                    'odcs_version': 'v3.0.2',
                    'schema': 'sensor_readings',
                    'rule_type': 'explicit',
                    'field': 'sensor_status',
                    'description': 'Validate sensor status values',
                },
            },
            {
                'check': {
                    'function': 'regex_match',
                    'arguments': {
                        'column': 'alert_email',
                        'regex': '^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\\.[a-zA-Z]{2,}$',
                    },
                },
                'name': 'valid_alert_email',
                'criticality': 'warn',
                'user_metadata': {
                    'contract_id': 'urn:datacontract:sensors:iot_sensor_data',
                    'contract_version': '2.1.0',
                    'odcs_version': 'v3.0.2',
                    'schema': 'sensor_readings',
                    'rule_type': 'explicit',
                    'field': 'alert_email',
                    'description': 'Validate email format',
                },
            },
            {
                'check': {
                    'function': 'is_data_fresh_per_time_window',
                    'arguments': {
                        'column': 'reading_timestamp',
                        'window_minutes': 60,
                        'min_records_per_window': 1,
                        'lookback_windows': 24,
                    },
                },
                'name': 'sensor_data_freshness',
                'criticality': 'error',
                'user_metadata': {
                    'contract_id': 'urn:datacontract:sensors:iot_sensor_data',
                    'contract_version': '2.1.0',
                    'odcs_version': 'v3.0.2',
                    'schema': 'sensor_readings',
                    'rule_type': 'explicit',
                    'description': 'Ensure sensor data is fresh and recent',
                },
            },
            {
                'check': {
                    'function': 'is_aggr_not_less_than',
                    'arguments': {'column': 'sensor_id', 'limit': 1, 'aggr_type': 'count'},
                },
                'name': 'dataset_not_empty',
                'criticality': 'warn',
                'user_metadata': {
                    'contract_id': 'urn:datacontract:sensors:iot_sensor_data',
                    'contract_version': '2.1.0',
                    'odcs_version': 'v3.0.2',
                    'schema': 'sensor_readings',
                    'rule_type': 'explicit',
                    'description': 'Ensure dataset contains data',
                },
            },
            {
                'check': {'function': 'is_not_null_and_not_empty', 'for_each_column': ['technician_id', 'alert_email']},
                'name': 'technician_and_email_are_mandatory_for_high_alerts',
                'criticality': 'warn',
                'user_metadata': {
                    'contract_id': 'urn:datacontract:sensors:iot_sensor_data',
                    'contract_version': '2.1.0',
                    'odcs_version': 'v3.0.2',
                    'schema': 'sensor_readings',
                    'rule_type': 'explicit',
                    'description': 'Ensure technician_id and alert_email are present for high alert levels',
                },
                'filter': 'alert_level in (\'high\', \'critical\')',
            },
            {
                'check': {
                    'function': 'has_valid_schema',
                    'arguments': {
                        'expected_schema': (
                            'col_string STRING, col_varchar STRING, col_char STRING, col_int INT, col_integer INT, '
                            'col_smallint SMALLINT, col_tinyint TINYINT, col_long BIGINT, col_bigint BIGINT, '
                            'col_float FLOAT, col_double DOUBLE, col_number DOUBLE, col_decimal DECIMAL(10,2), '
                            'col_decimal_precision DECIMAL(12,4), col_numeric DECIMAL(8,2), col_boolean BOOLEAN, '
                            'col_bool BOOLEAN, col_date DATE, col_timestamp TIMESTAMP, col_datetime TIMESTAMP, '
                            'col_binary BINARY, col_object BINARY, col_array ARRAY<STRING>'
                        ),
                        'strict': True,
                    },
                },
                'name': 'all_data_types_schema_validation',
                'criticality': 'error',
                'user_metadata': {
                    'contract_id': 'urn:datacontract:sensors:iot_sensor_data',
                    'contract_version': '2.1.0',
                    'odcs_version': 'v3.0.2',
                    'schema': 'all_data_types',
                    'rule_type': 'schema_validation',
                },
            },
        ]

    def create_basic_contract(
        self,
        schema_name: str = "test_table",
        properties: list[dict] | None = None,
        contract_id: str = "test",
        contract_version: str = "1.0.0",
    ) -> dict:
        """
        Create a basic ODCS v3.x contract dictionary with specified properties.

        Args:
            schema_name: Name of the schema.
            properties: List of ODCS v3.x property dictionaries. Each property should have:
                       - name: property name
                       - logicalType: data type (string, number, integer, etc.)
                       - required: boolean (optional)
                       - unique: boolean (optional)
                       - logicalTypeOptions: dict with pattern, minimum, maximum, etc. (optional)
                       - quality: list of quality checks (optional)
            contract_id: Contract ID.
            contract_version: Contract version.

        Returns:
            An ODCS v3.x contract dictionary.
        """
        if properties is None:
            properties = [{"name": "user_id", "physicalType": "STRING", "required": True}]

        return {
            "kind": "DataContract",
            "apiVersion": "v3.0.2",
            "id": contract_id,
            "name": contract_id,
            "version": contract_version,
            "status": "active",
            "schema": [{"name": schema_name, "physicalType": "table", "properties": properties}],
        }

    def create_contract_with_quality(
        self,
        property_name: str,
        logical_type: str,
        quality_checks: list[dict],
        schema_name: str = "test_table",
    ) -> dict:
        """
        Create an ODCS v3.x contract with quality checks for a single property.

        Args:
            property_name: Name of the property.
            logical_type: Logical type of the property (string, number, etc.).
            quality_checks: List of ODCS v3.x quality check dictionaries.
                           For DQX rules, use format:
                           {
                               "type": "custom",
                               "engine": "dqx",
                               "implementation": {
                                   "name": "rule_name",
                                   "criticality": "error|warn",
                                   "check": {"function": "...", "arguments": {...}}
                               }
                           }
            schema_name: Name of the schema.

        Returns:
            An ODCS v3.x contract dictionary with quality checks.
        """
        # All quality checks should already be in ODCS v3.x format. physicalType required for schema validation.
        property_def = {
            "name": property_name,
            "logicalType": logical_type,
            "physicalType": "STRING",
            "quality": quality_checks,
        }
        return self.create_basic_contract(schema_name=schema_name, properties=[property_def])

    def create_test_contract_file(
        self,
        user_id_pattern: str = "^USER-[0-9]{4}$",
        age_min: int = 0,
        age_max: int = 120,
        status_values: list[str] | None = None,
        custom_contract: dict | None = None,
    ) -> str:
        """
        Create a temporary ODCS v3.x contract file for testing.

        Args:
            user_id_pattern: Pattern for user_id property.
            age_min: Minimum age value.
            age_max: Maximum age value.
            status_values: List of valid status values.
            custom_contract: Optional custom contract dict to use instead of default.

        Returns:
            Path to the temporary contract file.
        """
        if custom_contract:
            contract_dict = custom_contract
        else:
            if status_values is None:
                status_values = ["active", "inactive"]

            # Create ODCS v3.x properties directly. physicalType required (Unity Catalog).
            properties: list[dict] = [
                {
                    "name": "user_id",
                    "physicalType": "STRING",
                    "logicalType": "string",
                    "required": True,
                    "logicalTypeOptions": {"pattern": user_id_pattern},
                },
                {
                    "name": "age",
                    "physicalType": "INT",
                    "logicalType": "integer",
                    "logicalTypeOptions": {"minimum": age_min, "maximum": age_max},
                },
                {
                    "name": "status",
                    "physicalType": "STRING",
                    "logicalType": "string",
                    "logicalTypeOptions": {"pattern": f"^({'|'.join(status_values)})$"},  # enum as pattern
                },
            ]

            contract_dict = self.create_basic_contract(schema_name="users", properties=properties)

        with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
            yaml.safe_dump(contract_dict, f)
            return f.name

    def _generate_rules_and_get_schema_ddl(
        self, generator, temp_path, generate_predefined_rules=True, process_text_rules=False
    ):
        """Generate rules from temp contract file and return (schema_rules, expected_schema_ddl)."""
        rules = generator.generate_rules_from_contract(
            contract_file=temp_path,
            generate_predefined_rules=generate_predefined_rules,
            process_text_rules=process_text_rules,
        )
        schema_rules = get_schema_validation_rules(rules)
        ddl = schema_rules[0]["check"]["arguments"]["expected_schema"] if schema_rules else None
        return schema_rules, ddl

    def _assert_unity_ddl_contains(self, ddl, expected_substrings):
        """Assert that each expected substring appears in the DDL string."""
        assert ddl is not None, "Expected non-empty DDL"
        for substring in expected_substrings:
            assert substring in ddl, f"Expected DDL to contain {substring!r}, got: {ddl!r}"

    def _assert_special_column_escapes_in_ddl(self, schema_rules, ddl):
        """Assert DDL backtick-escapes special/digit-starting column names (Databricks/ANSI)."""
        assert len(schema_rules) == 1
        assert ddl is not None
        assert "`col-name` STRING" in ddl
        assert "`col name` STRING" in ddl
        assert "`123col` STRING" in ddl, "Identifiers starting with digit must be backtick-escaped"
        assert "normal_col STRING" in ddl

    def _generate_range_rules(self, generator, prop: dict, api_version: str = "v3.0.2") -> list[dict]:
        """Generate predefined rules for a single property and return those for its range bounds."""
        contract_dict = self.create_basic_contract(properties=[prop])
        contract_dict["apiVersion"] = api_version
        temp_path = self.create_test_contract_file(custom_contract=contract_dict)
        try:
            rules = generator.generate_rules_from_contract(
                contract_file=temp_path,
                generate_predefined_rules=True,
                process_text_rules=False,
                generate_schema_validation=False,
            )
        finally:
            os.unlink(temp_path)
        return [r for r in rules if r["name"].endswith(_RANGE_RULE_NAME_SUFFIXES)]


class TestDataContractGeneratorBasic(DataContractGeneratorTestBase):
    """Test basic data contract generator functionality."""

    def test_import_error_without_datacontract_cli(self, generator):
        """Test that appropriate error is raised if datacontract-cli not installed."""
        # This test documents the expected behavior when neither contract nor file is provided
        # In dev env with datacontract-cli, it will raise ValueError
        with pytest.raises(ParameterError):
            generator.generate_rules_from_contract(contract_file=None, contract=None)

    def test_requires_either_contract_or_file(self, generator):
        """Test that either contract or contract_file must be provided."""
        with pytest.raises(ParameterError, match="Either 'contract' or 'contract_file' must be provided"):
            generator.generate_rules_from_contract()

    def test_requires_either_valid_contract_object(self, generator):
        """Test that either contract or contract_file must be provided."""
        with pytest.raises(ParameterError, match="DataContract has no contract"):
            generator.generate_rules_from_contract(DataContract())

    def test_cannot_provide_both_contract_and_file(self, generator, sample_contract_path):
        """Test that both contract and contract_file cannot be provided."""
        contract = DataContract(data_contract_file=sample_contract_path)
        with pytest.raises(ParameterError, match="Cannot provide both"):
            generator.generate_rules_from_contract(contract=contract, contract_file=sample_contract_path)

    def test_unsupported_contract_format(self, generator, sample_contract_path):
        """Test error for unsupported contract format."""
        with pytest.raises(ParameterError, match="Contract format 'unknown' not supported"):
            generator.generate_rules_from_contract(contract_file=sample_contract_path, contract_format="unknown")

    def test_init_raises_when_llm_engine_provided_but_llm_extras_missing(self, mock_workspace_client, monkeypatch):
        """Test that DataContractRulesGenerator raises ImportError when llm_engine given but LLM deps missing."""
        monkeypatch.setattr(contract_rules_generator_module, "missing_required_packages", lambda _: True)
        with pytest.raises(ImportError, match="pip install databricks-labs-dqx\\[llm\\]"):
            DataContractRulesGenerator(workspace_client=mock_workspace_client, llm_engine=Mock())

    def test_explicit_rule_with_criticality_warn(self, generator):
        """Test that explicit DQX rules preserve 'warn' criticality from contract."""
        contract_dict = self.create_contract_with_quality(
            property_name="email",
            logical_type="string",
            quality_checks=[
                {
                    "type": "custom",
                    "engine": "dqx",
                    "implementation": {
                        "criticality": "warn",  # Explicitly set to warn
                        "check": {
                            "function": "regex_match",
                            "arguments": {
                                "column": "email",
                                "regex": "^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\\.[a-zA-Z]{2,}$",
                            },
                        },
                    },
                }
            ],
        )

        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            rules = generator.generate_rules_from_contract(
                contract_file=temp_path,
                generate_predefined_rules=False,
                process_text_rules=False,
            )

            explicit = [r for r in rules if r.get("user_metadata", {}).get("rule_type") == "explicit"]
            assert len(explicit) == 1
            assert explicit[0]["criticality"] == "warn"  # Should preserve 'warn' from contract
            assert explicit[0]["check"]["function"] == "regex_match"
        finally:
            os.unlink(temp_path)

    def test_explicit_rule_with_criticality_error(self, generator):
        """Test that explicit DQX rules preserve 'error' criticality from contract."""
        contract_dict = self.create_contract_with_quality(
            property_name="user_id",
            logical_type="string",
            quality_checks=[
                {
                    "type": "custom",
                    "engine": "dqx",
                    "implementation": {
                        "criticality": "error",  # Explicitly set to error
                        "check": {
                            "function": "is_not_null_and_not_empty",
                            "arguments": {"column": "user_id", "trim_strings": True},
                        },
                    },
                }
            ],
        )

        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            rules = generator.generate_rules_from_contract(
                contract_file=temp_path,
                generate_predefined_rules=False,
                process_text_rules=False,
            )

            explicit = [r for r in rules if r.get("user_metadata", {}).get("rule_type") == "explicit"]
            assert len(explicit) == 1
            assert explicit[0]["criticality"] == "error"  # Should preserve 'error' from contract
            assert explicit[0]["check"]["function"] == "is_not_null_and_not_empty"
        finally:
            os.unlink(temp_path)

    def test_explicit_rule_without_criticality_uses_dqx_default(self, generator):
        """Test that explicit DQX rules without criticality use DQX's default (error)."""
        contract_dict = self.create_contract_with_quality(
            property_name="user_id",
            logical_type="string",
            quality_checks=[
                {
                    "type": "custom",
                    "engine": "dqx",
                    "implementation": {
                        # No criticality specified
                        "check": {
                            "function": "is_not_null",
                            "arguments": {"column": "user_id"},
                        },
                    },
                }
            ],
        )

        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            rules = generator.generate_rules_from_contract(
                contract_file=temp_path,
                generate_predefined_rules=False,
                process_text_rules=False,
            )

            explicit = [r for r in rules if r.get("user_metadata", {}).get("rule_type") == "explicit"]
            assert len(explicit) == 1
            # When criticality is not specified in contract, it won't be in the rule
            # DQX engine will use its default 'error' when applying the rule
            assert "criticality" not in explicit[0] or explicit[0].get("criticality") == "error"
            assert explicit[0]["check"]["function"] == "is_not_null"
        finally:
            os.unlink(temp_path)

    def test_predefined_rules_use_default_criticality(self, generator):
        """Test that predefined rules use the default_criticality parameter."""
        contract_dict = self.create_basic_contract(
            properties=[{"name": "user_id", "physicalType": "STRING", "logicalType": "string", "required": True}]
        )

        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            # Generate with warn as default
            rules = generator.generate_rules_from_contract(
                contract_file=temp_path,
                generate_predefined_rules=True,
                process_text_rules=False,
                default_criticality="warn",
            )

            predefined = [r for r in rules if r.get("user_metadata", {}).get("rule_type") == "predefined"]
            assert len(predefined) == 1
            assert predefined[0]["criticality"] == "warn"  # Predefined rule should use default_criticality
            assert predefined[0]["check"]["function"] == "is_not_null"
        finally:
            os.unlink(temp_path)

    def test_schema_validation_raises_when_physical_type_missing(self, generator):
        """When a property has no physicalType, InvalidPhysicalTypeError is raised."""
        # Build contract manually so "b" has no physicalType (create_basic_contract would inject it).
        contract_dict = {
            "kind": "DataContract",
            "apiVersion": "v3.0.2",
            "id": "test:missing_pt",
            "name": "Missing PT",
            "version": "1.0.0",
            "status": "active",
            "schema": [
                {
                    "name": "missing_pt",
                    "physicalType": "table",
                    "properties": [
                        {"name": "a", "physicalType": "STRING"},
                        {"name": "b", "logicalType": "integer"},
                    ],
                }
            ],
        }
        temp_path = self.create_test_contract_file(custom_contract=contract_dict)
        try:
            with pytest.raises(InvalidPhysicalTypeError) as exc_info:
                generator.generate_rules_from_contract(
                    contract_file=temp_path,
                    generate_predefined_rules=False,
                    process_text_rules=False,
                )
            assert "physicalType is required" in str(exc_info.value)
            assert "missing_pt" in str(exc_info.value)
            assert "b" in str(exc_info.value)
        finally:
            os.unlink(temp_path)

    def test_schema_validation_raises_when_physical_type_invalid(self, generator):
        """When physicalType is not a valid Unity Catalog type, InvalidPhysicalTypeError is raised."""
        contract_dict = self.create_basic_contract(
            schema_name="invalid_pt",
            properties=[
                {"name": "a", "physicalType": "STRING"},
                {"name": "b", "physicalType": "varchar(100)"},  # ODCS-style, not Unity
            ],
        )
        temp_path = self.create_test_contract_file(custom_contract=contract_dict)
        try:
            with pytest.raises(InvalidPhysicalTypeError) as exc_info:
                generator.generate_rules_from_contract(
                    contract_file=temp_path,
                    generate_predefined_rules=False,
                    process_text_rules=False,
                )
            assert "not a valid Unity Catalog" in str(exc_info.value)
            assert "invalid_pt" in str(exc_info.value)
            assert "b" in str(exc_info.value)
        finally:
            os.unlink(temp_path)

    def test_schema_validation_ddl_escapes_special_column_names(self, generator):
        """Test that column names with special chars or starting with digit are backtick-escaped (Databricks/ANSI)."""
        contract_dict = self.create_basic_contract(
            schema_name="special_cols",
            properties=[
                {"name": "col-name", "physicalType": "STRING"},
                {"name": "col name", "physicalType": "STRING"},
                {"name": "123col", "physicalType": "STRING"},
                {"name": "normal_col", "physicalType": "STRING"},
            ],
        )
        temp_path = self.create_test_contract_file(custom_contract=contract_dict)
        try:
            schema_rules, ddl = self._generate_rules_and_get_schema_ddl(
                generator, temp_path, generate_predefined_rules=False
            )
            self._assert_special_column_escapes_in_ddl(schema_rules, ddl)
        finally:
            os.unlink(temp_path)

    def test_schema_with_only_nested_objects_includes_binary_column(self, generator):
        """Test that schema with only nested object properties produces one column as BINARY (Databricks byte sequence)."""
        contract_dict = {
            "kind": "DataContract",
            "apiVersion": "v3.0.2",
            "id": "test:nested_only",
            "name": "Nested Only",
            "version": "1.0.0",
            "status": "active",
            "schema": [
                {
                    "name": "nested_schema",
                    "physicalType": "table",
                    "properties": [
                        {
                            "name": "payload",
                            "physicalType": "BINARY",
                            "logicalType": "object",
                            "properties": [
                                {"name": "nested_field", "physicalType": "STRING", "logicalType": "string"},
                            ],
                        },
                    ],
                },
            ],
        }
        temp_path = self.create_test_contract_file(custom_contract=contract_dict)
        try:
            rules = generator.generate_rules_from_contract(
                contract_file=temp_path,
                generate_predefined_rules=False,
                process_text_rules=False,
            )
            schema_rules = get_schema_validation_rules(rules)
            assert len(schema_rules) == 1, "Nested object is represented as one BINARY column"
            ddl = schema_rules[0]["check"]["arguments"]["expected_schema"]
            assert "payload BINARY" in ddl
        finally:
            os.unlink(temp_path)

    def test_property_with_no_physical_type_raises(self, generator):
        """Test that property with no physicalType raises InvalidPhysicalTypeError."""
        contract_dict = self.create_basic_contract(
            schema_name="no_type",
            properties=[
                {"name": "untyped_col"},
            ],
        )
        temp_path = self.create_test_contract_file(custom_contract=contract_dict)
        try:
            with pytest.raises(InvalidPhysicalTypeError) as exc_info:
                generator.generate_rules_from_contract(
                    contract_file=temp_path,
                    generate_predefined_rules=False,
                    process_text_rules=False,
                )
            assert "physicalType is required" in str(exc_info.value)
            assert "untyped_col" in str(exc_info.value)
        finally:
            os.unlink(temp_path)

    def test_generate_rules_from_contract_file(self, generator, sample_contract_path):
        """Test generating rules from data contract file."""
        actual_rules = generator.generate_rules_from_contract(
            contract_file=sample_contract_path, generate_predefined_rules=True, process_text_rules=False
        )
        assert actual_rules == self.get_expected_contract_rules()

    def test_generate_rules_from_datacontract_object_and_path(self, generator, sample_contract_path):
        """Test generating rules from DataContract object - should produce same output as from file."""
        contract = DataContract(data_contract_file=sample_contract_path)
        rules_from_object = generator.generate_rules_from_contract(contract=contract, process_text_rules=False)
        assert rules_from_object == self.get_expected_contract_rules()

    def test_generate_rules_with_default_criticality(self, generator, sample_contract_path):
        """Test that default_criticality is correctly applied."""
        rules = generator.generate_rules_from_contract(
            contract_file=sample_contract_path, default_criticality="warn", process_text_rules=False
        )

        expected_contract_rules_warn = self.get_expected_contract_rules()
        for rule in expected_contract_rules_warn:
            # exclude explicit rules that have criticality set to error in the contract
            if rule["name"] not in {
                "sensor_id_not_empty",
                "valid_reading_timestamp",
                "calibration_date_logical",
                "sensor_data_freshness",
            }:
                rule["criticality"] = "warn"
        assert rules == expected_contract_rules_warn

    def test_generate_rules_and_skip_predefined_rules(self, generator, sample_contract_path):
        """Test that generate_predefined_rules=False skips predefined rules."""
        rules = generator.generate_rules_from_contract(
            contract_file=sample_contract_path,
            generate_predefined_rules=False,
            process_text_rules=False,
        )

        # Should have explicit rules plus schema validation (no predefined rules)
        # Sample ODCS v3.x contract has 2 schemas (sensor_readings, all_data_types) + 8 explicit DQX rules
        schema_rules = get_schema_validation_rules(rules)
        explicit_rules = [r for r in rules if r.get("user_metadata", {}).get("rule_type") == "explicit"]
        assert len(schema_rules) == 2
        assert len(explicit_rules) == 8
        assert len(rules) == 10

    def test_generate_rules_from_datacontract_obj_with_custom_check_func(
        self, mock_workspace_client, mock_spark, sample_contract_path
    ):
        """Test generating rules with custom check functions."""

        @register_rule("row")
        def not_ends_with_suffix(column: str, suffix: str):
            """
            Example of custom python row-level check function.
            """
            return make_condition(
                F.col(column).endswith(suffix), f"Column {column} ends with {suffix}", f"{column}_ends_with_{suffix}"
            )

        custom_check_functions = {"not_ends_with_suffix": not_ends_with_suffix}

        generator = DQGenerator(
            workspace_client=mock_workspace_client, spark=mock_spark, custom_check_functions=custom_check_functions
        )

        data_contract_str = """
        kind: DataContract
        apiVersion: v3.0.2
        id: urn:datacontract:sensors:iot_sensor_data
        name: IoT Sensor Data Quality Contract
        version: 2.1.0
        status: active

        schema:
          - name: sensor_readings
            physicalType: table
            properties:
              - name: sensor_id
                physicalType: STRING
                logicalType: string
                quality:
                  # Explicit check with error criticality
                  - type: custom
                    engine: dqx
                    description: Sensor ID must not be empty
                    implementation:
                      criticality: error
                      name: sensor_id_not_empty
                      check:
                        function: is_not_null_and_not_empty
                        arguments:
                          column: sensor_id
                          trim_strings: true
                  - type: custom
                    engine: dqx
                    description: Sensor name must not end with '_test'
                    implementation:
                      criticality: error
                      name: sensor_name_not_end_with_test
                      check:
                        function: not_ends_with_suffix
                        arguments:
                          column: sensor_name
                          suffix: _test
              - name: sensor_name
                physicalType: STRING
                logicalType: string"""

        contract = DataContract(data_contract_str=data_contract_str)

        # Generate rules with text processing enabled
        rules = generator.generate_rules_from_contract(
            contract=contract,
            generate_predefined_rules=False,
            process_text_rules=False,
        )

        # Verify rules were generated
        expected_rules = [
            {
                "check": {
                    "function": "is_not_null_and_not_empty",
                    "arguments": {"column": "sensor_id", "trim_strings": True},
                },
                "name": "sensor_id_not_empty",
                "criticality": "error",
                "user_metadata": {
                    "contract_id": "urn:datacontract:sensors:iot_sensor_data",
                    "contract_version": "2.1.0",
                    "odcs_version": "v3.0.2",
                    "schema": "sensor_readings",
                    "rule_type": "explicit",
                    "field": "sensor_id",
                },
            },
            {
                "check": {
                    "function": "not_ends_with_suffix",
                    "arguments": {"column": "sensor_name", "suffix": "_test"},
                },
                "name": "sensor_name_not_end_with_test",
                "criticality": "error",
                "user_metadata": {
                    "contract_id": "urn:datacontract:sensors:iot_sensor_data",
                    "contract_version": "2.1.0",
                    "odcs_version": "v3.0.2",
                    "schema": "sensor_readings",
                    "rule_type": "explicit",
                    "field": "sensor_id",
                },
            },
        ]

        explicit_rules = [r for r in rules if r.get("user_metadata", {}).get("rule_type") == "explicit"]
        assert len(explicit_rules) == len(expected_rules), f"Explicit rules count mismatch: {explicit_rules}"
        assert len(get_schema_validation_rules(rules)) == 1, "Expected one schema_validation rule"
        for exp in expected_rules:
            match = next(
                (r for r in explicit_rules if r.get("name") == exp.get("name") and r.get("check") == exp.get("check")),
                None,
            )
            assert match is not None, f"No matching rule for expected {exp} in {explicit_rules}"


class TestDataContractGeneratorContractLoading(DataContractGeneratorTestBase):
    """Tests for loading contracts from datacontract-cli DataContract objects."""

    @pytest.mark.parametrize("source", ["data_contract_str", "data_contract"])
    def test_generate_rules_from_datacontract_object_without_path(self, generator, sample_contract_path, source):
        """Test generating rules from a DataContract built from a YAML string or a parsed ODCS model."""
        with open(sample_contract_path, encoding="utf-8") as f:
            contract_str = f.read()
        if source == "data_contract_str":
            contract = DataContract(data_contract_str=contract_str)
        else:
            contract = DataContract(data_contract=OpenDataContractStandard.model_validate(yaml.safe_load(contract_str)))
        rules = generator.generate_rules_from_contract(contract=contract, process_text_rules=False)
        assert rules == self.get_expected_contract_rules()

    def test_unsupported_datacontract_cli_version_raises_clear_error(self, generator):
        """Test that a DataContract without the string attribute DQX reads gives a version error."""
        contract = DataContract()
        delattr(contract, "_data_contract_str")
        with pytest.raises(
            ParameterError,
            match=r"datacontract-cli version .* does not support '_data_contract_str'. Install a datacontract-cli version >=1\.2\.0 and <2\.0",
        ):
            generator.generate_rules_from_contract(contract)

    def test_datacontract_still_stores_the_string_input(self):
        """Fails when a datacontract-cli upgrade renames the attribute DQX reads for string contracts."""
        assert "_data_contract_str" in vars(DataContract(data_contract_str="kind: DataContract"))

    # An unquoted impossible date is resolved by PyYAML as a timestamp, which raises a bare
    # ValueError while loading; both load paths must report it as an ODCSContractError instead.
    _CONTRACT_WITH_IMPOSSIBLE_DATE = """
    kind: DataContract
    apiVersion: v3.0.2
    id: impossible-date
    name: impossible-date
    version: 1.0.0
    status: active
    schema:
      - name: test_table
        physicalType: table
        properties:
          - name: d
            physicalType: DATE
            logicalType: date
            logicalTypeOptions:
              maximum: 2024-13-01
    """

    def test_impossible_unquoted_date_in_contract_file_raises_odcs_error(self, generator, tmp_path):
        """Test that an impossible unquoted date in a contract file names the bad value."""
        contract_path = tmp_path / "contract.yaml"
        contract_path.write_text(self._CONTRACT_WITH_IMPOSSIBLE_DATE, encoding="utf-8")

        with pytest.raises(ODCSContractError, match=r"'2024-13-01' isn't a valid date"):
            generator.generate_rules_from_contract(contract_file=str(contract_path), process_text_rules=False)

    def test_impossible_unquoted_date_in_datacontract_object_raises_odcs_error(self, generator):
        """Test that an impossible unquoted date in a DataContract object names the bad value."""
        contract = DataContract(data_contract_str=self._CONTRACT_WITH_IMPOSSIBLE_DATE)

        with pytest.raises(ODCSContractError, match=r"'2024-13-01' isn't a valid date"):
            generator.generate_rules_from_contract(contract=contract, process_text_rules=False)

    def test_impossible_unquoted_timestamp_in_contract_file_raises_odcs_error(self, generator, tmp_path):
        """Test that an impossible time of day is reported as an invalid date or timestamp."""
        contract_path = tmp_path / "contract.yaml"
        contract_path.write_text(
            self._CONTRACT_WITH_IMPOSSIBLE_DATE.replace("2024-13-01", "2024-01-01 25:00:00"), encoding="utf-8"
        )

        with pytest.raises(ODCSContractError, match=r"'2024-01-01 25:00:00' isn't a valid date or timestamp"):
            generator.generate_rules_from_contract(contract_file=str(contract_path), process_text_rules=False)

    def test_invalid_yaml_scalar_in_contract_file_raises_odcs_error(self, generator, tmp_path):
        """Test that a non-timestamp YAML value error is also reported as an ODCSContractError."""
        contract_path = tmp_path / "contract.yaml"
        contract_path.write_text(
            self._CONTRACT_WITH_IMPOSSIBLE_DATE.replace("2024-13-01", '!!int "12x"'), encoding="utf-8"
        )

        with pytest.raises(ODCSContractError, match=r"invalid literal for int\(\) with base 10: '12x'"):
            generator.generate_rules_from_contract(contract_file=str(contract_path), process_text_rules=False)

    @pytest.mark.parametrize(
        "earlier_text",
        [
            "# old example 2023-02-29\n",
            "    description: don't use 2023-02-29 as an example\n",
        ],
    )
    def test_impossible_date_names_failing_value_not_earlier_text(self, generator, tmp_path, earlier_text):
        """Test that an impossible date in a comment or string is not blamed for the failing bound."""
        contract_text = self._CONTRACT_WITH_IMPOSSIBLE_DATE.replace("2024-13-01", "2024-02-30")
        if earlier_text.startswith("#"):
            contract_text = earlier_text + contract_text
        else:
            contract_text = contract_text.replace("    status: active\n", "    status: active\n" + earlier_text)
        contract_path = tmp_path / "contract.yaml"
        contract_path.write_text(contract_text, encoding="utf-8")

        with pytest.raises(ODCSContractError, match=r"'2024-02-30' isn't a valid date"):
            generator.generate_rules_from_contract(contract_file=str(contract_path), process_text_rules=False)


class TestDataContractGeneratorSchemaValidation(DataContractGeneratorTestBase):
    """Tests for schema validation rule generation (has_valid_schema, physicalType)."""

    def test_schema_validation_rule_generated_by_default(self, generator, sample_contract_path):
        """Test that rules include has_valid_schema per schema when the contract defines a schema."""
        rules = generator.generate_rules_from_contract(
            contract_file=sample_contract_path, generate_predefined_rules=False, process_text_rules=False
        )
        schema_rules = get_schema_validation_rules(rules)
        assert len(schema_rules) >= 1, "Expected at least one schema validation rule"
        assert schema_rules[0]["check"]["arguments"]["strict"] is True
        assert schema_rules[0]["user_metadata"]["schema"] == "sensor_readings"
        assert "expected_schema" in schema_rules[0]["check"]["arguments"]

    def test_schema_validation_disabled_when_generate_schema_validation_false(self, generator, sample_contract_path):
        """Test that when generate_schema_validation=False, no has_valid_schema rules are generated."""
        rules = generator.generate_rules_from_contract(
            contract_file=sample_contract_path,
            generate_predefined_rules=True,
            process_text_rules=False,
            generate_schema_validation=False,
        )
        schema_rules = get_schema_validation_rules(rules)
        assert len(schema_rules) == 0, "Expected no schema validation rules when generate_schema_validation=False"
        assert len(rules) > 0, "Other rules (e.g. predefined, explicit) should still be present"

    def test_schema_validation_strict_true_by_default(self, generator):
        """Test that default generation produces schema_validation rules with strict=True."""
        contract_dict = self.create_basic_contract(
            properties=[{"name": "id", "physicalType": "STRING"}, {"name": "x", "physicalType": "INT"}]
        )
        temp_path = self.create_test_contract_file(custom_contract=contract_dict)
        try:
            rules = generator.generate_rules_from_contract(
                contract_file=temp_path, generate_predefined_rules=False, process_text_rules=False
            )
            schema_rules = get_schema_validation_rules(rules)
            assert len(schema_rules) == 1
            assert schema_rules[0]["check"]["arguments"]["strict"] is True
        finally:
            os.unlink(temp_path)

    def test_schema_validation_strict_false_passed_through(self, generator):
        """Test that strict_schema_validation=False produces rules with strict=False."""
        contract_dict = self.create_basic_contract(
            properties=[{"name": "id", "physicalType": "STRING"}, {"name": "x", "physicalType": "INT"}]
        )
        temp_path = self.create_test_contract_file(custom_contract=contract_dict)
        try:
            rules = generator.generate_rules_from_contract(
                contract_file=temp_path,
                generate_predefined_rules=False,
                process_text_rules=False,
                strict_schema_validation=False,
            )
            schema_rules = get_schema_validation_rules(rules)
            assert len(schema_rules) == 1
            assert schema_rules[0]["check"]["arguments"]["strict"] is False
        finally:
            os.unlink(temp_path)

    def test_schema_validation_expected_schema_matches_contract(self, generator):
        """Test that derived expected_schema DDL matches contract properties (physicalType = Unity types)."""
        contract_dict = self.create_basic_contract(
            properties=[
                {"name": "id", "physicalType": "STRING", "required": True},
                {"name": "amount", "physicalType": "DOUBLE"},
                {"name": "created_at", "physicalType": "TIMESTAMP"},
            ]
        )
        temp_path = self.create_test_contract_file(custom_contract=contract_dict)
        try:
            rules = generator.generate_rules_from_contract(
                contract_file=temp_path,
                generate_predefined_rules=False,
                process_text_rules=False,
            )
            schema_rules = get_schema_validation_rules(rules)
            assert len(schema_rules) == 1
            ddl = schema_rules[0]["check"]["arguments"]["expected_schema"]
            assert "id STRING" in ddl
            assert "amount DOUBLE" in ddl
            assert "created_at TIMESTAMP" in ddl  # physicalType used as-is (Unity Catalog)
        finally:
            os.unlink(temp_path)

    def test_schema_validation_ddl_uses_unity_physical_type(self, generator):
        """Test that expected_schema uses physicalType (Unity Catalog) as-is when valid."""
        contract_dict = self.create_basic_contract(
            schema_name="unity_types",
            properties=[
                {"name": "id", "physicalType": "STRING"},
                {"name": "amount", "physicalType": "DOUBLE"},
                {"name": "qty", "physicalType": "INT"},
                {"name": "big_id", "physicalType": "BIGINT"},
                {"name": "flag", "physicalType": "BOOLEAN"},
                {"name": "dt", "physicalType": "DATE"},
                {"name": "ts", "physicalType": "TIMESTAMP"},
                {"name": "raw", "physicalType": "BINARY"},
                {"name": "dec_precision", "physicalType": "DECIMAL(12,4)"},
                {"name": "arr_col", "physicalType": "ARRAY<STRING>"},
            ],
        )
        temp_path = self.create_test_contract_file(custom_contract=contract_dict)
        try:
            schema_rules, ddl = self._generate_rules_and_get_schema_ddl(
                generator, temp_path, generate_predefined_rules=False
            )
            assert len(schema_rules) == 1
            self._assert_unity_ddl_contains(
                ddl,
                [
                    "id STRING",
                    "amount DOUBLE",
                    "qty INT",
                    "big_id BIGINT",
                    "flag BOOLEAN",
                    "dt DATE",
                    "ts TIMESTAMP",
                    "raw BINARY",
                    "dec_precision DECIMAL(12,4)",
                    "arr_col ARRAY<STRING>",
                ],
            )
        finally:
            os.unlink(temp_path)

    def test_schema_validation_decimal_physical_type_normalized_no_spaces(self, generator):
        """DECIMAL with spaces in physicalType is normalized to DECIMAL(p,s) for consistent DDL."""
        contract_dict = self.create_basic_contract(
            properties=[
                {"name": "id", "physicalType": "STRING"},
                {"name": "amount", "physicalType": "DECIMAL ( 10 , 2 )"},
            ],
        )
        temp_path = self.create_test_contract_file(custom_contract=contract_dict)
        try:
            schema_rules, ddl = self._generate_rules_and_get_schema_ddl(
                generator, temp_path, generate_predefined_rules=False
            )
            assert len(schema_rules) == 1
            assert "amount DECIMAL(10,2)" in ddl, "DECIMAL must be normalized without spaces for strict schema match"
            assert "DECIMAL ( 10 , 2 )" not in ddl, "DDL must not retain spaces from physicalType input"
        finally:
            os.unlink(temp_path)

    def test_schema_validation_complex_physical_type_normalized_uppercase(self, generator):
        """Complex types (ARRAY, MAP, STRUCT) are normalized to uppercase for consistent DDL."""
        contract_dict = self.create_basic_contract(
            properties=[
                {"name": "tags", "physicalType": "array<string>"},
                {"name": "meta", "physicalType": "map<string, int>"},
            ],
        )
        temp_path = self.create_test_contract_file(custom_contract=contract_dict)
        try:
            schema_rules, ddl = self._generate_rules_and_get_schema_ddl(
                generator, temp_path, generate_predefined_rules=False
            )
            assert len(schema_rules) == 1
            assert "tags ARRAY<STRING>" in ddl, "Complex types must be normalized to uppercase"
            assert "meta MAP<STRING,INT>" in ddl, "MAP type must be normalized to uppercase"
            assert "array<string>" not in ddl and "map<string" not in ddl, "DDL must not retain lowercase type"
        finally:
            os.unlink(temp_path)


class TestDataContractGeneratorSchemaValidationRecursiveAndDecimal(DataContractGeneratorTestBase):
    """Tests for recursive type validation, DECIMAL limits, recursion depth, and nameless-property warnings."""

    def test_schema_validation_recursive_invalid_inner_type_array(self, generator):
        """ARRAY<NOT_A_TYPE> raises InvalidPhysicalTypeError."""
        contract_dict = self.create_basic_contract(
            properties=[{"name": "col", "physicalType": "ARRAY<NOT_A_TYPE>"}],
        )
        temp_path = self.create_test_contract_file(custom_contract=contract_dict)
        try:
            with pytest.raises(InvalidPhysicalTypeError) as exc_info:
                generator.generate_rules_from_contract(
                    contract_file=temp_path,
                    generate_predefined_rules=False,
                    process_text_rules=False,
                )
            assert "NOT_A_TYPE" in str(exc_info.value) or "not a valid" in str(exc_info.value).lower()
        finally:
            os.unlink(temp_path)

    def test_schema_validation_recursive_invalid_inner_type_map_value(self, generator):
        """MAP<STRING, NOT_A_TYPE> raises InvalidPhysicalTypeError."""
        contract_dict = self.create_basic_contract(
            properties=[{"name": "col", "physicalType": "MAP<STRING, NOT_A_TYPE>"}],
        )
        temp_path = self.create_test_contract_file(custom_contract=contract_dict)
        try:
            with pytest.raises(InvalidPhysicalTypeError):
                generator.generate_rules_from_contract(
                    contract_file=temp_path,
                    generate_predefined_rules=False,
                    process_text_rules=False,
                )
        finally:
            os.unlink(temp_path)

    def test_schema_validation_recursive_invalid_inner_type_map_key(self, generator):
        """MAP<NOT_A_TYPE, INT> raises InvalidPhysicalTypeError."""
        contract_dict = self.create_basic_contract(
            properties=[{"name": "col", "physicalType": "MAP<NOT_A_TYPE, INT>"}],
        )
        temp_path = self.create_test_contract_file(custom_contract=contract_dict)
        try:
            with pytest.raises(InvalidPhysicalTypeError):
                generator.generate_rules_from_contract(
                    contract_file=temp_path,
                    generate_predefined_rules=False,
                    process_text_rules=False,
                )
        finally:
            os.unlink(temp_path)

    def test_schema_validation_recursive_invalid_inner_type_struct(self, generator):
        """STRUCT<a:INT, b:NOT_A_TYPE> raises InvalidPhysicalTypeError."""
        contract_dict = self.create_basic_contract(
            properties=[{"name": "col", "physicalType": "STRUCT<a:INT, b:NOT_A_TYPE>"}],
        )
        temp_path = self.create_test_contract_file(custom_contract=contract_dict)
        try:
            with pytest.raises(InvalidPhysicalTypeError):
                generator.generate_rules_from_contract(
                    contract_file=temp_path,
                    generate_predefined_rules=False,
                    process_text_rules=False,
                )
        finally:
            os.unlink(temp_path)

    def test_schema_validation_recursive_invalid_nested_array_map(self, generator):
        """ARRAY<MAP<STRING, BAD>> raises InvalidPhysicalTypeError."""
        contract_dict = self.create_basic_contract(
            properties=[{"name": "col", "physicalType": "ARRAY<MAP<STRING, BAD>>"}],
        )
        temp_path = self.create_test_contract_file(custom_contract=contract_dict)
        try:
            with pytest.raises(InvalidPhysicalTypeError):
                generator.generate_rules_from_contract(
                    contract_file=temp_path,
                    generate_predefined_rules=False,
                    process_text_rules=False,
                )
        finally:
            os.unlink(temp_path)

    def test_schema_validation_recursive_invalid_struct_array_inner(self, generator):
        """STRUCT<x:ARRAY<INVALID>> raises InvalidPhysicalTypeError."""
        contract_dict = self.create_basic_contract(
            properties=[{"name": "col", "physicalType": "STRUCT<x:ARRAY<INVALID>>"}],
        )
        temp_path = self.create_test_contract_file(custom_contract=contract_dict)
        try:
            with pytest.raises(InvalidPhysicalTypeError):
                generator.generate_rules_from_contract(
                    contract_file=temp_path,
                    generate_predefined_rules=False,
                    process_text_rules=False,
                )
        finally:
            os.unlink(temp_path)

    def test_schema_validation_recursive_valid_array_array_int(self, generator):
        """ARRAY<ARRAY<INT>> is valid and appears in DDL."""
        contract_dict = self.create_basic_contract(
            properties=[{"name": "col", "physicalType": "ARRAY<ARRAY<INT>>"}],
        )
        temp_path = self.create_test_contract_file(custom_contract=contract_dict)
        try:
            schema_rules, ddl = self._generate_rules_and_get_schema_ddl(
                generator, temp_path, generate_predefined_rules=False
            )
            assert len(schema_rules) == 1
            self._assert_unity_ddl_contains(ddl, ["col ARRAY<ARRAY<INT>>"])
        finally:
            os.unlink(temp_path)

    def test_schema_validation_recursive_valid_map_string_array_int(self, generator):
        """MAP<STRING, ARRAY<INT>> is valid and appears in DDL."""
        contract_dict = self.create_basic_contract(
            properties=[{"name": "col", "physicalType": "MAP<STRING, ARRAY<INT>>"}],
        )
        temp_path = self.create_test_contract_file(custom_contract=contract_dict)
        try:
            schema_rules, ddl = self._generate_rules_and_get_schema_ddl(
                generator, temp_path, generate_predefined_rules=False
            )
            assert len(schema_rules) == 1
            self._assert_unity_ddl_contains(ddl, ["col MAP<STRING,ARRAY<INT>>"])
        finally:
            os.unlink(temp_path)

    def test_schema_validation_recursive_valid_struct_with_array(self, generator):
        """STRUCT<a:INT, b:ARRAY<STRING>> is valid and appears in DDL."""
        contract_dict = self.create_basic_contract(
            properties=[{"name": "col", "physicalType": "STRUCT<a:INT, b:ARRAY<STRING>>"}],
        )
        temp_path = self.create_test_contract_file(custom_contract=contract_dict)
        try:
            schema_rules, ddl = self._generate_rules_and_get_schema_ddl(
                generator, temp_path, generate_predefined_rules=False
            )
            assert len(schema_rules) == 1
            assert "col STRUCT<" in ddl
            assert "a:INT" in ddl
            assert "b:ARRAY<STRING>" in ddl
        finally:
            os.unlink(temp_path)

    def test_schema_validation_recursive_valid_struct_nested_struct(self, generator):
        """STRUCT<a:STRUCT<x:INT, y:STRING>> is valid and appears in DDL."""
        contract_dict = self.create_basic_contract(
            properties=[{"name": "col", "physicalType": "STRUCT<a:STRUCT<x:INT, y:STRING>>"}],
        )
        temp_path = self.create_test_contract_file(custom_contract=contract_dict)
        try:
            schema_rules, ddl = self._generate_rules_and_get_schema_ddl(
                generator, temp_path, generate_predefined_rules=False
            )
            assert len(schema_rules) == 1
            assert "col STRUCT<" in ddl
            assert "a:STRUCT<" in ddl
            assert "x:INT" in ddl
            assert "y:STRING" in ddl
        finally:
            os.unlink(temp_path)

    def test_schema_validation_recursive_valid_deep_array(self, generator):
        """ARRAY<ARRAY<ARRAY<STRING>>> is valid."""
        contract_dict = self.create_basic_contract(
            properties=[{"name": "col", "physicalType": "ARRAY<ARRAY<ARRAY<STRING>>>"}],
        )
        temp_path = self.create_test_contract_file(custom_contract=contract_dict)
        try:
            schema_rules, ddl = self._generate_rules_and_get_schema_ddl(
                generator, temp_path, generate_predefined_rules=False
            )
            assert len(schema_rules) == 1
            assert "ARRAY<ARRAY<ARRAY<STRING>>>" in ddl
        finally:
            os.unlink(temp_path)

    def test_schema_validation_recursion_limit_exceeded(self, generator):
        """Type nested beyond max depth raises InvalidPhysicalTypeError."""
        depth = 52  # One more than _MAX_TYPE_RECURSION_DEPTH (50)
        nested = "STRING"
        for _ in range(depth):
            nested = f"ARRAY<{nested}>"
        contract_dict = self.create_basic_contract(
            properties=[{"name": "col", "physicalType": nested}],
        )
        temp_path = self.create_test_contract_file(custom_contract=contract_dict)
        try:
            with pytest.raises(InvalidPhysicalTypeError) as exc_info:
                generator.generate_rules_from_contract(
                    contract_file=temp_path,
                    generate_predefined_rules=False,
                    process_text_rules=False,
                )
            assert "depth" in str(exc_info.value).lower() or "50" in str(exc_info.value)
        finally:
            os.unlink(temp_path)

    def test_schema_validation_decimal_precision_over_38_raises(self, generator):
        """DECIMAL(100,2) raises InvalidPhysicalTypeError."""
        contract_dict = self.create_basic_contract(
            properties=[{"name": "col", "physicalType": "DECIMAL(100,2)"}],
        )
        temp_path = self.create_test_contract_file(custom_contract=contract_dict)
        try:
            with pytest.raises(InvalidPhysicalTypeError) as exc_info:
                generator.generate_rules_from_contract(
                    contract_file=temp_path,
                    generate_predefined_rules=False,
                    process_text_rules=False,
                )
            assert "38" in str(exc_info.value) or "precision" in str(exc_info.value).lower()
        finally:
            os.unlink(temp_path)

    def test_schema_validation_decimal_scale_over_precision_raises(self, generator):
        """DECIMAL(10,50) raises InvalidPhysicalTypeError."""
        contract_dict = self.create_basic_contract(
            properties=[{"name": "col", "physicalType": "DECIMAL(10,50)"}],
        )
        temp_path = self.create_test_contract_file(custom_contract=contract_dict)
        try:
            with pytest.raises(InvalidPhysicalTypeError) as exc_info:
                generator.generate_rules_from_contract(
                    contract_file=temp_path,
                    generate_predefined_rules=False,
                    process_text_rules=False,
                )
            assert "scale" in str(exc_info.value).lower() or "precision" in str(exc_info.value).lower()
        finally:
            os.unlink(temp_path)

    def test_schema_validation_decimal_38_10_accepted(self, generator):
        """DECIMAL(38,10) is accepted (Spark max precision)."""
        contract_dict = self.create_basic_contract(
            properties=[{"name": "col", "physicalType": "DECIMAL(38,10)"}],
        )
        temp_path = self.create_test_contract_file(custom_contract=contract_dict)
        try:
            schema_rules, ddl = self._generate_rules_and_get_schema_ddl(
                generator, temp_path, generate_predefined_rules=False
            )
            assert len(schema_rules) == 1
            assert "col DECIMAL(38,10)" in ddl
        finally:
            os.unlink(temp_path)

    def test_schema_validation_nameless_property_warns_in_ddl_and_schema_info(self, generator, caplog):
        """Skipping property without name logs warning in DDL and schema_info paths."""
        contract_dict = self.create_basic_contract(
            properties=[
                {"name": "valid_col", "physicalType": "STRING"},
                {"name": "", "physicalType": "INT"},  # nameless
            ],
        )
        temp_path = self.create_test_contract_file(custom_contract=contract_dict)
        try:
            with caplog.at_level(logging.WARNING):
                generator.generate_rules_from_contract(
                    contract_file=temp_path,
                    generate_predefined_rules=True,
                    process_text_rules=False,
                )
            # Both _schema_object_to_ddl and _build_schema_info_from_model (via text/predefined path) may see props
            # Predefined rules iterate properties and skip nameless with warning; DDL path also skips with warning
            assert any("has a field with no 'name'" in rec.message for rec in caplog.records)
        finally:
            os.unlink(temp_path)


class TestDataContractGeneratorPredefinedRules(DataContractGeneratorTestBase):
    """Test predefined rule generation from field constraints."""

    def test_required_field_generates_is_not_null(self, generator):
        """Test that required fields generate is_not_null rules."""
        # Create a simple contract with a required property
        contract_dict = self.create_basic_contract(
            properties=[{"name": "user_id", "physicalType": "STRING", "logicalType": "string", "required": True}]
        )

        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            rules = generator.generate_rules_from_contract(
                contract_file=temp_path,
                generate_predefined_rules=True,
                process_text_rules=False,
            )

            predefined = [r for r in rules if r.get("user_metadata", {}).get("rule_type") == "predefined"]
            assert len(predefined) == 1
            assert predefined[0]["check"]["function"] == "is_not_null"
            assert predefined[0]["check"]["arguments"]["column"] == "user_id"
            assert predefined[0]["user_metadata"]["dimension"] == "completeness"
        finally:
            os.unlink(temp_path)

    def test_unique_field_generates_is_unique(self, generator):
        """Test that unique fields generate is_unique rules."""
        contract_dict = self.create_basic_contract(
            properties=[{"name": "user_id", "physicalType": "STRING", "logicalType": "string", "unique": True}]
        )

        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            rules = generator.generate_rules_from_contract(contract_file=temp_path)

            unique_rules = [r for r in rules if r["check"]["function"] == "is_unique"]
            assert len(unique_rules) == 1
            assert unique_rules[0]["check"]["arguments"]["columns"] == ["user_id"]
        finally:
            os.unlink(temp_path)

    def test_enum_generates_is_in_list(self, generator):
        """Test that enum fields generate regex_match rules (ODCS v3.x uses pattern for enums)."""
        contract_dict = self.create_basic_contract(
            properties=[
                {
                    "name": "status",
                    "physicalType": "STRING",
                    "logicalType": "string",
                    "logicalTypeOptions": {"pattern": "^(active|inactive|pending)$"},
                }
            ]
        )

        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            rules = generator.generate_rules_from_contract(contract_file=temp_path)
            self._verify_enum_pattern_rules(rules)
        finally:
            os.unlink(temp_path)

    def _verify_enum_pattern_rules(self, rules):
        """Helper to verify enum pattern rules."""
        # In ODCS v3.x, enum is converted to pattern, which generates regex_match
        pattern_rules = [r for r in rules if r["check"]["function"] == "regex_match"]
        assert len(pattern_rules) == 1
        # Pattern should be: ^(active|inactive|pending)$
        assert "regex" in pattern_rules[0]["check"]["arguments"]
        regex_pattern = pattern_rules[0]["check"]["arguments"]["regex"]
        # Verify all enum values are in the pattern
        assert "active" in regex_pattern
        assert "inactive" in regex_pattern
        assert "pending" in regex_pattern

    def test_pattern_generates_regex_match(self, generator):
        """Test that pattern fields generate regex_match rules."""
        contract_dict = self.create_basic_contract(
            properties=[
                {
                    "name": "code",
                    "physicalType": "STRING",
                    "logicalType": "string",
                    "logicalTypeOptions": {"pattern": "^[A-Z]{3}-[0-9]{4}$"},
                }
            ]
        )

        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            rules = generator.generate_rules_from_contract(contract_file=temp_path)

            pattern_rules = [r for r in rules if r["check"]["function"] == "regex_match"]
            assert len(pattern_rules) == 1
            assert pattern_rules[0]["check"]["arguments"]["regex"] == "^[A-Z]{3}-[0-9]{4}$"
        finally:
            os.unlink(temp_path)

    def test_range_generates_is_in_range(self, generator):
        """Test that minimum/maximum generate is_in_range rules."""
        contract_dict = self.create_basic_contract(
            properties=[
                {
                    "name": "age",
                    "physicalType": "INT",
                    "logicalType": "integer",
                    "logicalTypeOptions": {"minimum": 0, "maximum": 120},
                }
            ]
        )

        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            rules = generator.generate_rules_from_contract(contract_file=temp_path)

            range_rules = [r for r in rules if r["check"]["function"] == "is_in_range"]
            assert len(range_rules) == 1
            assert range_rules[0]["check"]["arguments"]["min_limit"] == 0
            assert range_rules[0]["check"]["arguments"]["max_limit"] == 120
        finally:
            os.unlink(temp_path)

    def test_format_generates_date_validation(self, generator):
        """Test that format generates date/timestamp validation rules."""
        contract_dict = self.create_basic_contract(
            properties=[
                {
                    "name": "event_date",
                    "physicalType": "DATE",
                    "logicalType": "date",
                    "logicalTypeOptions": {"format": "yyyy-MM-dd"},
                },
                {
                    "name": "event_time",
                    "physicalType": "TIMESTAMP",
                    "logicalType": "timestamp",
                    "logicalTypeOptions": {"format": "yyyy-MM-dd HH:mm:ss"},
                },
            ]
        )

        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            rules = generator.generate_rules_from_contract(contract_file=temp_path)

            date_rules = [r for r in rules if r["check"]["function"] == "is_valid_date"]
            timestamp_rules = [r for r in rules if r["check"]["function"] == "is_valid_timestamp"]

            assert len(date_rules) == 1
            assert date_rules[0]["check"]["arguments"] == {"column": "event_date", "date_format": "yyyy-MM-dd"}
            assert len(timestamp_rules) == 1
            assert timestamp_rules[0]["check"]["arguments"] == {
                "column": "event_time",
                "timestamp_format": "yyyy-MM-dd HH:mm:ss",
            }
        finally:
            os.unlink(temp_path)

    @pytest.mark.parametrize(
        "string_format, expected_function",
        [
            ("email", "is_valid_email"),
            ("uuid", "is_valid_uuid"),
            ("uri", "is_valid_url"),
            ("ipv4", "is_valid_ipv4_address"),
            ("ipv6", "is_valid_ipv6_address"),
        ],
    )
    def test_format_on_string_type_generates_validity_check(self, generator, caplog, string_format, expected_function):
        """Test that a supported format on a string field generates the matching validity check."""
        contract_dict = self.create_basic_contract(
            properties=[
                {
                    "name": "contact",
                    "physicalType": "STRING",
                    "logicalType": "string",
                    "logicalTypeOptions": {"format": string_format},
                }
            ]
        )

        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            with caplog.at_level(logging.WARNING):
                rules = generator.generate_rules_from_contract(
                    contract_file=temp_path, generate_schema_validation=False, process_text_rules=False
                )

            assert [r["check"] for r in rules] == [{"function": expected_function, "arguments": {"column": "contact"}}]
            assert rules[0]["name"] == f"contact_valid_{string_format}_format"
            assert rules[0]["criticality"] == "error"
            assert rules[0]["user_metadata"].items() >= {"dimension": "validity", "rule_type": "predefined"}.items()
            assert not [r for r in caplog.records if r.name == contract_rules_generator_module.__name__]
        finally:
            os.unlink(temp_path)

    @pytest.mark.parametrize(
        "string_format, logged_format",
        [
            ("hostname", "hostname"),
            ("yyyy-MM-dd", "yyyy-MM-dd"),
            ("EMAIL", "EMAIL"),
            (["email"], "['email']"),
        ],
    )
    def test_unsupported_format_on_string_type_is_skipped_with_warning(
        self, generator, caplog, string_format, logged_format
    ):
        """Test that an unsupported format on a string field generates no rule and logs a warning."""
        contract_dict = self.create_basic_contract(
            properties=[
                {
                    "name": "status",
                    "physicalType": "STRING",
                    "logicalType": "string",
                    "required": True,
                    "logicalTypeOptions": {"format": string_format},
                }
            ]
        )

        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            with caplog.at_level(logging.WARNING):
                rules = generator.generate_rules_from_contract(
                    contract_file=temp_path, generate_schema_validation=False, process_text_rules=False
                )

            assert [r["check"]["function"] for r in rules] == ["is_not_null"]
            assert (
                f"Format '{logged_format}' isn't supported for string field 'status'; skipping it. "
                "Supported formats: email, uuid, uri, ipv4, ipv6." in caplog.messages
            )
        finally:
            os.unlink(temp_path)

    def test_metadata_contains_contract_info(self, generator, sample_contract_path):
        """Test that generated rules contain contract metadata."""
        rules = generator.generate_rules_from_contract(contract_file=sample_contract_path, process_text_rules=False)

        for rule in rules:
            metadata = rule["user_metadata"]
            assert "contract_id" in metadata
            assert "contract_version" in metadata
            assert "odcs_version" in metadata
            assert "schema" in metadata
            # field is optional (not present for schema-level rules)
            assert "rule_type" in metadata
            assert metadata["rule_type"] in {"predefined", "explicit", "text_llm", "schema_validation"}

    def test_missing_datacontract_cli_dependency(self, generator, monkeypatch):
        """Test error when datacontract-cli is not installed."""
        monkeypatch.setattr(generator_module, "DATACONTRACT_ENABLED", False)

        # Attempt to generate rules should raise ImportError
        with pytest.raises(MissingParameterError, match="Data contract support requires datacontract-cli"):
            generator.generate_rules_from_contract(contract_file="dummy.yaml")

    def test_nested_fields_generate_rules(self, generator):
        """Test that nested field structures generate rules with proper column paths."""
        contract_dict = self.create_basic_contract(
            properties=[
                {
                    "name": "customer",
                    "physicalType": "BINARY",
                    "logicalType": "object",
                    "required": True,
                    "properties": [
                        {"name": "name", "physicalType": "STRING", "logicalType": "string", "required": True},
                        {
                            "name": "email",
                            "physicalType": "STRING",
                            "logicalType": "string",
                            "required": True,
                            "logicalTypeOptions": {"pattern": "^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\\.[a-zA-Z]{2,}$"},
                        },
                        {
                            "name": "billing",
                            "physicalType": "BINARY",
                            "logicalType": "object",
                            "required": True,
                            "properties": [
                                {"name": "note", "physicalType": "STRING", "logicalType": "string"},
                            ],
                        },
                        {
                            "name": "address",
                            "physicalType": "BINARY",
                            "logicalType": "object",
                            "properties": [
                                {"name": "street", "physicalType": "STRING", "logicalType": "string", "required": True},
                                {"name": "city", "physicalType": "STRING", "logicalType": "string", "required": True},
                                {
                                    "name": "zipcode",
                                    "physicalType": "STRING",
                                    "logicalType": "string",
                                    "logicalTypeOptions": {"pattern": "^[0-9]{5}$"},
                                },
                            ],
                        },
                    ],
                }
            ]
        )

        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            self._verify_nested_field_rules(generator, temp_path)
        finally:
            os.unlink(temp_path)

    def test_predefined_rules_quote_dotted_property_names(self, generator: DQGenerator, tmp_path: Path) -> None:
        contract = self.create_basic_contract(
            properties=[
                {
                    "name": "customer.info",
                    "logicalType": "object",
                    "required": True,
                    "properties": [
                        {
                            "name": "note",
                            "logicalType": "string",
                            "logicalTypeOptions": {"minLength": 2},
                        }
                    ],
                },
                {"name": "customer.id", "logicalType": "string", "unique": True},
            ]
        )
        contract_file = tmp_path / "contract.yaml"
        contract_file.write_text(yaml.safe_dump(contract), encoding="utf-8")
        rules = generator.generate_rules_from_contract(
            contract_file=str(contract_file),
            generate_schema_validation=False,
            process_text_rules=False,
            default_criticality="warn",
        )

        by_name = {rule["name"]: rule for rule in rules}
        object_rule = by_name["customer.info_is_null"]
        assert object_rule["check"] == {"function": "is_not_null", "arguments": {"column": "`customer.info`"}}
        assert object_rule["criticality"] == "warn"
        assert object_rule["user_metadata"] == {
            "contract_id": "test",
            "contract_version": "1.0.0",
            "odcs_version": "v3.0.2",
            "schema": "test_table",
            "field": "customer.info",
            "dimension": "completeness",
            "rule_type": "predefined",
        }
        assert by_name["customer.info.note_too_short"]["check"] == {
            "function": "sql_expression",
            "arguments": {"expression": "LENGTH(`customer.info`.note) >= 2", "columns": ["`customer.info`.note"]},
        }
        assert by_name["customer.id_not_unique"]["check"] == {
            "function": "is_unique",
            "arguments": {"columns": ["`customer.id`"]},
        }

    def _verify_nested_field_rules(self, generator, contract_file):
        """Helper to verify nested field rule generation."""
        rules = generator.generate_rules_from_contract(
            contract_file=contract_file, generate_predefined_rules=True, process_text_rules=False
        )

        null_columns = [
            rule["check"]["arguments"]["column"] for rule in rules if rule["check"]["function"] == "is_not_null"
        ]
        assert sorted(null_columns) == sorted(
            [
                "customer",
                "customer.billing",
                "customer.name",
                "customer.email",
                "customer.address.street",
                "customer.address.city",
            ]
        )

        # Verify nested column paths are generated correctly
        rule_columns = {
            rule["check"]["arguments"].get("column") for rule in rules if "column" in rule["check"]["arguments"]
        }

        # Should have nested paths like customer.name, customer.address.street
        assert "customer.name" in rule_columns, "Should have nested path customer.name"
        assert "customer.email" in rule_columns, "Should have nested path customer.email"
        assert "customer.address.street" in rule_columns, "Should have deeply nested path"
        assert "customer.address.city" in rule_columns, "Should have deeply nested path"

        # Check that metadata also contains the nested paths (skip schema_validation rules; they have no 'field')
        for rule in rules:
            if "field" not in rule.get("user_metadata", {}):
                continue
            field = rule["user_metadata"]["field"]
            assert "." in field or field == "customer", f"Nested fields should have dot notation: {field}"

        return rules

    def test_fields_without_quality_checks(self, generator):
        """Test that fields without quality checks are handled gracefully."""
        contract_dict = self.create_basic_contract(
            properties=[
                {"name": "id", "physicalType": "STRING", "logicalType": "string", "required": True},
                {"name": "optional_field", "physicalType": "STRING", "logicalType": "string", "required": False},
                {"name": "another_field", "physicalType": "STRING", "logicalType": "string"},
            ]
        )

        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            rules = generator.generate_rules_from_contract(
                contract_file=temp_path,
                generate_predefined_rules=True,
                process_text_rules=False,
            )

            # Should only generate predefined rule for required field (plus schema_validation)
            predefined = [r for r in rules if r.get("user_metadata", {}).get("rule_type") == "predefined"]
            assert len(predefined) == 1, "Should only generate one predefined rule for field with constraints"
            assert predefined[0]["check"]["arguments"]["column"] == "id"

        finally:
            os.unlink(temp_path)

    def test_empty_text_description_skipped(self, generator):
        """Test that text quality checks with empty/whitespace descriptions are skipped."""
        contract_dict = self.create_contract_with_quality(
            property_name="user_id",
            logical_type="string",
            quality_checks=[
                {"type": "text", "description": ""},  # Empty description
                {"type": "text", "description": "   "},  # Whitespace only
            ],
        )

        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            rules = generator.generate_rules_from_contract(
                contract_file=temp_path,
                generate_predefined_rules=False,
                process_text_rules=True,
            )

            # Should generate no text_llm rules; only schema_validation when schema is present
            text_rules = [r for r in rules if r.get("user_metadata", {}).get("rule_type") == "text_llm"]
            assert len(text_rules) == 0, "Should skip text rules with empty or whitespace-only descriptions"

        finally:
            os.unlink(temp_path)

    def test_contract_with_validation_warnings(self, generator, caplog):
        """Test that contract validation warnings are logged but don't prevent rule generation."""
        # Create a minimal ODCS v3.x contract
        contract_dict = {
            "kind": "DataContract",
            "apiVersion": "v3.0.2",
            "id": "test-minimal",
            "name": "test-minimal",
            "version": "1.0.0",
            "status": "active",
            "schema": [
                {
                    "name": "test_table",
                    "physicalType": "table",
                    "properties": [
                        {"name": "user_id", "physicalType": "STRING", "logicalType": "string", "required": True},
                    ],
                }
            ],
        }

        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            # Should still generate rules despite warnings
            with caplog.at_level("WARNING"):
                rules = generator.generate_rules_from_contract(
                    contract_file=temp_path, generate_predefined_rules=True, process_text_rules=False
                )

            # Should generate rules successfully
            assert len(rules) > 0, "Should generate rules despite validation warnings"

            # Note: Validation warnings from datacontract-cli may or may not be logged
            # depending on the contract structure, but the important thing is rules are generated

        finally:
            os.unlink(temp_path)

    def test_multiple_models_in_contract(self, generator):
        """Test that contracts with multiple schemas generate rules for all schemas (predefined only)."""
        contract_dict = {
            "kind": "DataContract",
            "apiVersion": "v3.0.2",
            "id": "multi-model-test",
            "name": "multi-model-test",
            "version": "1.0.0",
            "status": "active",
            "schema": [
                {
                    "name": "users",
                    "physicalType": "table",
                    "properties": [
                        {"name": "user_id", "physicalType": "STRING", "logicalType": "string", "required": True},
                        {"name": "email", "physicalType": "STRING", "logicalType": "string", "required": True},
                    ],
                },
                {
                    "name": "orders",
                    "physicalType": "table",
                    "properties": [
                        {"name": "order_id", "physicalType": "STRING", "logicalType": "string", "required": True},
                        {"name": "user_id", "physicalType": "STRING", "logicalType": "string", "required": True},
                    ],
                },
            ],
        }

        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            rules = generator.generate_rules_from_contract(
                contract_file=temp_path,
                generate_predefined_rules=True,
                process_text_rules=False,
            )

            # Should generate rules for both schemas (2 schema_validation + 4 predefined is_not_null)
            schemas_in_rules = {rule["user_metadata"]["schema"] for rule in rules}
            assert "users" in schemas_in_rules, "Should have rules for users schema"
            assert "orders" in schemas_in_rules, "Should have rules for orders schema"

            # 2 schema_validation + 4 predefined (2 required per schema)
            assert len(rules) == 6, f"Should have 6 rules (2 schema + 4 predefined), got {len(rules)}"

        finally:
            os.unlink(temp_path)

    def test_multiple_schemas_with_schema_validation(self, generator):
        """Test that contracts with multiple schemas get one schema_validation rule per schema."""
        contract_dict = {
            "kind": "DataContract",
            "apiVersion": "v3.0.2",
            "id": "multi-schema-sv",
            "name": "multi-schema-sv",
            "version": "1.0.0",
            "status": "active",
            "schema": [
                {
                    "name": "users",
                    "physicalType": "table",
                    "properties": [
                        {"name": "user_id", "physicalType": "STRING", "logicalType": "string", "required": True},
                        {"name": "email", "physicalType": "STRING", "logicalType": "string", "required": True},
                    ],
                },
                {
                    "name": "orders",
                    "physicalType": "table",
                    "properties": [
                        {"name": "order_id", "physicalType": "STRING", "logicalType": "string", "required": True},
                        {"name": "user_id", "physicalType": "STRING", "logicalType": "string", "required": True},
                    ],
                },
            ],
        }
        temp_path = self.create_test_contract_file(custom_contract=contract_dict)
        try:
            rules = generator.generate_rules_from_contract(
                contract_file=temp_path,
                generate_predefined_rules=True,
                process_text_rules=False,
            )
            schema_validation_rules = get_schema_validation_rules(rules)
            assert len(schema_validation_rules) == 2, "Expected one schema_validation rule per schema"
            names = {r["name"] for r in schema_validation_rules}
            assert "users_schema_validation" in names
            assert "orders_schema_validation" in names
        finally:
            os.unlink(temp_path)

    def test_field_with_multiple_constraints(self, generator):
        """Test that fields with multiple constraints generate multiple rules."""
        contract_dict = self.create_basic_contract(
            properties=[
                {
                    "name": "product_code",
                    "physicalType": "STRING",
                    "logicalType": "string",
                    "required": True,
                    "unique": True,
                    "logicalTypeOptions": {
                        "pattern": "^PROD-[0-9]{6}$",
                        "minLength": 11,
                        "maxLength": 11,
                    },
                }
            ]
        )

        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            rules = generator.generate_rules_from_contract(
                contract_file=temp_path, generate_predefined_rules=True, process_text_rules=False
            )

            # Should generate multiple rules for different constraints
            rule_functions = [rule["check"]["function"] for rule in rules]

            # Required → is_not_null
            assert "is_not_null" in rule_functions, "Should have is_not_null rule"

            # Unique → is_unique
            assert "is_unique" in rule_functions, "Should have is_unique rule"

            # Pattern → regex_match
            assert "regex_match" in rule_functions, "Should have regex_match rule"

            # Should have at least 3 rules
            assert len(rules) >= 3, f"Should have at least 3 rules, got {len(rules)}"

        finally:
            os.unlink(temp_path)

    def test_explicit_rules_with_different_criticalities(self, generator):
        """Test that explicit rules preserve their individual criticality levels."""
        contract_dict = self.create_contract_with_quality(
            property_name="data",
            logical_type="string",
            quality_checks=[
                {
                    "type": "custom",
                    "engine": "dqx",
                    "implementation": {
                        "criticality": "error",
                        "name": "check1",
                        "check": {"function": "is_not_null", "arguments": {"column": "data"}},
                    },
                },
                {
                    "type": "custom",
                    "engine": "dqx",
                    "implementation": {
                        "criticality": "warn",
                        "name": "check2",
                        "check": {
                            "function": "is_not_null_and_not_empty",
                            "arguments": {"column": "data", "trim_strings": True},
                        },
                    },
                },
            ],
        )

        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            rules = generator.generate_rules_from_contract(
                contract_file=temp_path,
                generate_predefined_rules=False,
                process_text_rules=False,
            )

            # Should have 2 explicit rules with different criticalities plus schema validation
            explicit = [r for r in rules if r.get("user_metadata", {}).get("rule_type") == "explicit"]
            assert len(explicit) == 2, f"Should have 2 explicit rules, got {len(explicit)}"

            criticalities = {rule["criticality"] for rule in explicit}
            assert "error" in criticalities, "Should have error criticality"
            assert "warn" in criticalities, "Should have warn criticality"

        finally:
            os.unlink(temp_path)


class TestDataContractGeneratorConstraints(DataContractGeneratorTestBase):
    """Test constraint-specific predefined rule generation."""

    def test_field_with_only_minimum_constraint(self, generator):
        """Test that a float minimum generates a row-level is_not_less_than rule."""
        rules = self._generate_range_rules(
            generator,
            {
                "name": "temperature",
                "physicalType": "DOUBLE",
                "logicalType": "number",
                "logicalTypeOptions": {"minimum": -273.15},
            },
        )

        assert len(rules) == 1
        assert rules[0]["name"] == "temperature_below_minimum"
        assert rules[0]["check"] == {
            "function": "is_not_less_than",
            "arguments": {"column": "temperature", "limit": -273.15},
        }

    def test_field_with_only_maximum_constraint(self, generator):
        """Test that a float maximum generates a row-level is_not_greater_than rule."""
        rules = self._generate_range_rules(
            generator,
            {
                "name": "humidity",
                "physicalType": "DOUBLE",
                "logicalType": "number",
                "logicalTypeOptions": {"maximum": 100.0},
            },
        )

        assert len(rules) == 1
        assert rules[0]["name"] == "humidity_above_maximum"
        assert rules[0]["check"] == {
            "function": "is_not_greater_than",
            "arguments": {"column": "humidity", "limit": 100.0},
        }

    def test_range_rule_escapes_column_requiring_escaping(self, generator):
        """Test that a column name that requires SQL escaping is back-quoted in the range check, as in every rule."""
        rules = self._generate_range_rules(
            generator,
            {
                "name": "Päivämäärä",
                "physicalType": "DOUBLE",
                "logicalType": "number",
                "logicalTypeOptions": {"minimum": 0.0, "maximum": 100.0},
            },
        )

        assert len(rules) == 1
        assert rules[0]["check"] == {
            "function": "is_in_range",
            "arguments": {"column": "`Päivämäärä`", "min_limit": 0.0, "max_limit": 100.0},
        }
        assert rules[0]["name"] == "Päivämäärä_out_of_range"
        assert rules[0]["user_metadata"]["field"] == "Päivämäärä"

    def test_range_rule_on_nested_field_quotes_only_the_segment_needing_it(self, generator):
        """Test that a nested text field's range check back-quotes only the path segment that needs it."""
        contract_dict = self.create_basic_contract(
            properties=[
                {
                    "name": "order",
                    "logicalType": "object",
                    "physicalType": "STRUCT<`gross margin`: STRING>",
                    "properties": [
                        {
                            "name": "gross margin",
                            "logicalType": "number",
                            "physicalType": "STRING",
                            "logicalTypeOptions": {"maximum": 1.0},
                        }
                    ],
                }
            ]
        )
        temp_path = self.create_test_contract_file(custom_contract=contract_dict)
        try:
            rules = generator.generate_rules_from_contract(
                contract_file=temp_path, process_text_rules=False, generate_schema_validation=False
            )
        finally:
            os.unlink(temp_path)

        range_rules = [rule for rule in rules if rule["name"].endswith("_above_maximum")]
        assert [(rule["name"], rule["check"], rule["user_metadata"]["field"]) for rule in range_rules] == [
            (
                "order.gross margin_above_maximum",
                {
                    "function": "is_not_greater_than",
                    "arguments": {"column": "try_cast(`order`.`gross margin` AS DOUBLE)", "limit": 1.0},
                },
                "order.gross margin",
            )
        ]

    def test_field_with_only_integer_maximum_constraint(self, generator):
        """Test that an integer maximum generates a row-level is_not_greater_than rule, not an aggregate check."""
        rules = self._generate_range_rules(
            generator,
            {"name": "age", "physicalType": "INT", "logicalType": "integer", "logicalTypeOptions": {"maximum": 150}},
        )

        assert len(rules) == 1
        assert rules[0]["name"] == "age_above_maximum"
        assert rules[0]["check"] == {"function": "is_not_greater_than", "arguments": {"column": "age", "limit": 150}}

    def test_field_with_only_integer_minimum_constraint(self, generator):
        """Test that an integer minimum generates a row-level is_not_less_than rule, not an aggregate check."""
        rules = self._generate_range_rules(
            generator,
            {"name": "quantity", "physicalType": "INT", "logicalType": "integer", "logicalTypeOptions": {"minimum": 0}},
        )

        assert len(rules) == 1
        assert rules[0]["name"] == "quantity_below_minimum"
        assert rules[0]["check"] == {"function": "is_not_less_than", "arguments": {"column": "quantity", "limit": 0}}

    @pytest.mark.parametrize(
        "logical_type, physical_type, options, function, limits, name_suffix",
        [
            ("integer", "INT", {"minimum": 0}, "is_not_less_than", {"limit": 0}, "below_minimum"),
            ("integer", "INT", {"maximum": 10}, "is_not_greater_than", {"limit": 10}, "above_maximum"),
            ("number", "DOUBLE", {"maximum": 99.5}, "is_not_greater_than", {"limit": 99.5}, "above_maximum"),
            (
                "number",
                "DOUBLE",
                {"minimum": 0.0, "maximum": 1.0},
                "is_in_range",
                {"min_limit": 0.0, "max_limit": 1.0},
                "out_of_range",
            ),
            (
                "date",
                "DATE",
                {"minimum": datetime.date(2020, 1, 1)},
                "is_not_less_than",
                {"limit": "2020-01-01"},
                "below_minimum",
            ),
            (
                "date",
                "DATE",
                {"minimum": "2020-01-01", "maximum": "2030-12-31"},
                "is_in_range",
                {"min_limit": "2020-01-01", "max_limit": "2030-12-31"},
                "out_of_range",
            ),
            (
                "timestamp",
                "TIMESTAMP",
                {"minimum": datetime.datetime(2024, 1, 1, 10, 30)},
                "is_not_less_than",
                {"limit": "2024-01-01T10:30:00+00:00"},
                "below_minimum",
            ),
            (
                "timestamp",
                "TIMESTAMP",
                {"minimum": "2024-01-01T10:00:00+00:00"},
                "is_not_less_than",
                {"limit": "2024-01-01T10:00:00+00:00"},
                "below_minimum",
            ),
            (None, "INT", {"minimum": 1}, "is_not_less_than", {"limit": 1}, "below_minimum"),
            (
                "integer",
                "INT",
                {"minimum": 5, "maximum": 5},
                "is_in_range",
                {"min_limit": 5, "max_limit": 5},
                "out_of_range",
            ),
            (
                "timestamp",
                "TIMESTAMP",
                {"minimum": "2024-01-01T10:00:00Z"},
                "is_not_less_than",
                {"limit": "2024-01-01T10:00:00+00:00"},
                "below_minimum",
            ),
            (
                "datetime",
                "TIMESTAMP",
                {"maximum": "2024-01-01 10:00"},
                "is_not_greater_than",
                {"limit": "2024-01-01T10:00:00+00:00"},
                "above_maximum",
            ),
            (
                "timestamp",
                "TIMESTAMP",
                {"minimum": "2024-01-01T00:00:00", "maximum": "2024-12-31T00:00:00+00:00"},
                "is_in_range",
                {"min_limit": "2024-01-01T00:00:00+00:00", "max_limit": "2024-12-31T00:00:00+00:00"},
                "out_of_range",
            ),
            (
                "timestamp",
                "TIMESTAMP",
                {"minimum": "2024-01-01T12:00:00.1Z"},
                "is_not_less_than",
                {"limit": "2024-01-01T12:00:00.100000+00:00"},
                "below_minimum",
            ),
            (
                "timestamp",
                "TIMESTAMP",
                {"minimum": "2024-01-01T12:00:00.12+01:00"},
                "is_not_less_than",
                {"limit": "2024-01-01T12:00:00.120000+01:00"},
                "below_minimum",
            ),
            (
                "timestamp",
                "TIMESTAMP",
                {"maximum": "2024-01-01T12:00:00.1234"},
                "is_not_greater_than",
                {"limit": "2024-01-01T12:00:00.123400+00:00"},
                "above_maximum",
            ),
            (
                "timestamp",
                "TIMESTAMP",
                {"maximum": "2024-01-01 12:00:00.12345Z"},
                "is_not_greater_than",
                {"limit": "2024-01-01 12:00:00.123450+00:00"},
                "above_maximum",
            ),
        ],
    )
    def test_range_bounds_generate_row_level_checks(
        self, generator, caplog, logical_type, physical_type, options, function, limits, name_suffix
    ):
        """Test that range bounds of every supported kind generate one row-level check, without warnings."""
        prop = {"name": "value", "physicalType": physical_type, "logicalTypeOptions": options}
        if logical_type:
            prop["logicalType"] = logical_type

        with caplog.at_level(logging.WARNING):
            rules = self._generate_range_rules(generator, prop)

        assert rules == [
            {
                "check": {"function": function, "arguments": {"column": "value", **limits}},
                "name": f"value_{name_suffix}",
                "criticality": "error",
                "user_metadata": {
                    "contract_id": "test",
                    "contract_version": "1.0.0",
                    "odcs_version": "v3.0.2",
                    "schema": "test_table",
                    "field": "value",
                    "dimension": "validity",
                    "rule_type": "predefined",
                },
            }
        ]
        assert not [r for r in caplog.records if r.name == contract_rules_generator_module.__name__]

    @pytest.mark.parametrize(
        "logical_type, physical_type, options, warning",
        [
            ("integer", "INT", {"minimum": "abc"}, "Skipping minimum on 'value': 'abc' is not a number."),
            ("integer", "INT", {"minimum": "10"}, "Skipping minimum on 'value': '10' is not a number."),
            ("integer", "INT", {"exclusiveMinimum": "5"}, "Skipping exclusiveMinimum on 'value': '5' is not a number."),
            ("integer", "INT", {"minimum": True}, "Skipping minimum on 'value': 'True' is not a number."),
            ("integer", "INT", {"minimum": [1, 2]}, "Skipping minimum on 'value': '[1, 2]' is not a number."),
            ("number", "DOUBLE", {"maximum": float("inf")}, "Skipping maximum on 'value': 'inf' is not a number."),
            (
                "number",
                "DOUBLE",
                {"maximum": "2020-01-01"},
                "Skipping maximum on 'value': '2020-01-01' is not a number.",
            ),
            (
                "date",
                "DATE",
                {"maximum": "next week"},
                "Skipping maximum on 'value': 'next week' is not a date or timestamp.",
            ),
            ("date", "DATE", {"minimum": 5}, "Skipping minimum on 'value': '5' is not a date or timestamp."),
            (
                None,
                "INT",
                {"minimum": float("nan")},
                "Skipping minimum on 'value': 'nan' is not a number.",
            ),
            (
                None,
                "STRING",
                {"minimum": "other_column"},
                "Skipping minimum on 'value': 'other_column' is not a number, date or timestamp.",
            ),
            (
                "integer",
                "INT",
                {"exclusiveMinimum": True},
                "Skipping exclusiveMinimum on 'value': it is true, but there is no minimum to make exclusive.",
            ),
            (
                "number",
                "DOUBLE",
                {"exclusiveMaximum": float("inf")},
                "Skipping exclusiveMaximum on 'value': 'inf' is not a number.",
            ),
            (
                "number",
                "DOUBLE",
                {"maximum": float("nan")},
                "Skipping maximum on 'value': 'nan' is not a number.",
            ),
            (
                "date",
                "DATE",
                {"minimum": "20240101"},
                "Skipping minimum on 'value': '20240101' is not a date or timestamp.",
            ),
            (
                "timestamp",
                "TIMESTAMP",
                {"minimum": "2020-01-01T10"},
                "Skipping minimum on 'value': '2020-01-01T10' is not a date or timestamp.",
            ),
            (
                "date",
                "DATE",
                {"maximum": "2024-02-30"},
                "Skipping maximum on 'value': '2024-02-30' is not a date or timestamp.",
            ),
            (
                "timestamp",
                "TIMESTAMP",
                {"minimum": "2024-01-01T12:00:00.1234567Z"},
                "Skipping minimum on 'value': '2024-01-01T12:00:00.1234567Z' is not a date or timestamp.",
            ),
            (
                "string",
                "STRING",
                {"minimum": 5},
                "Skipping range bounds on 'value': ODCS defines no range bounds for logical type 'string'.",
            ),
            (
                "boolean",
                "BOOLEAN",
                {"minimum": 0},
                "Skipping range bounds on 'value': ODCS defines no range bounds for logical type 'boolean'.",
            ),
            (
                "time",
                "STRING",
                {"minimum": "08:00:00"},
                "Skipping range bounds on 'value': range bounds on time fields aren't supported yet.",
            ),
        ],
    )
    def test_invalid_range_bound_is_skipped_with_warning(
        self, generator, caplog, logical_type, physical_type, options, warning
    ):
        """Test that a bound that would be evaluated as a SQL expression generates no rule and logs why."""
        prop = {"name": "value", "physicalType": physical_type, "logicalTypeOptions": options}
        if logical_type:
            prop["logicalType"] = logical_type

        with caplog.at_level(logging.WARNING):
            rules = self._generate_range_rules(generator, prop)

        assert not rules
        assert warning in caplog.messages

    def test_valid_bound_is_kept_when_the_other_is_skipped(self, generator, caplog):
        """Test that an invalid maximum is skipped while the valid minimum still generates its rule."""
        with caplog.at_level(logging.WARNING):
            rules = self._generate_range_rules(
                generator,
                {
                    "name": "value",
                    "physicalType": "INT",
                    "logicalType": "integer",
                    "logicalTypeOptions": {"minimum": 0, "maximum": "abc"},
                },
            )

        assert [r["check"] for r in rules] == [
            {"function": "is_not_less_than", "arguments": {"column": "value", "limit": 0}}
        ]
        assert "Skipping maximum on 'value': 'abc' is not a number." in caplog.messages

    @pytest.mark.parametrize(
        "logical_type, options, reason",
        [
            ("integer", {"minimum": 10, "maximum": 1}, "no value is at least 10 and at most 1"),
            (
                "date",
                {"minimum": "2030-01-01", "maximum": "2020-01-01"},
                "no value is at least 2030-01-01 and at most 2020-01-01",
            ),
            (None, {"minimum": 1, "maximum": "2020-01-01"}, "the bounds mix numbers with dates or timestamps"),
            (None, {"minimum": 5, "exclusiveMaximum": "2024-01-01"}, "the bounds mix numbers with dates or timestamps"),
            ("integer", {"minimum": 10, "exclusiveMaximum": 5}, "no value is at least 10 and less than 5"),
            ("integer", {"exclusiveMinimum": 5, "exclusiveMaximum": 5}, "no value is greater than 5 and less than 5"),
            # Strict bounds can leave no whole value between them on integer and date fields
            ("integer", {"exclusiveMinimum": 5, "exclusiveMaximum": 6}, "no integer is greater than 5 and less than 6"),
            ("integer", {"exclusiveMinimum": 5, "maximum": 5.5}, "no integer is greater than 5 and at most 5.5"),
            ("integer", {"minimum": 5.2, "maximum": 5.8}, "no integer is at least 5.2 and at most 5.8"),
            (
                "date",
                {"exclusiveMinimum": "2024-01-01", "exclusiveMaximum": "2024-01-02"},
                "no date is greater than 2024-01-01 and less than 2024-01-02",
            ),
            (
                "integer",
                {"minimum": 5, "maximum": 5, "exclusiveMinimum": True},
                "no value is greater than 5 and at most 5",
            ),
            (
                "integer",
                {"minimum": 10, "maximum": 1, "exclusiveMinimum": True},
                "no value is greater than 10 and at most 1",
            ),
            (
                "timestamp",
                {"exclusiveMinimum": "2024-01-01T10:00:00+05:00", "exclusiveMaximum": "2024-01-01T05:00:00Z"},
                "no value is greater than 2024-01-01T10:00:00+05:00 and less than 2024-01-01T05:00:00+00:00",
            ),
            (
                None,
                {"minimum": 1, "maximum": "2024-01-01T12:00:00"},
                "the bounds mix numbers with dates or timestamps",
            ),
            (
                None,
                {"minimum": "2024-01-01T12:00:00Z", "maximum": 10},
                "the bounds mix numbers with dates or timestamps",
            ),
        ],
    )
    def test_unusable_range_is_skipped_with_warning(self, generator, caplog, logical_type, options, reason):
        """Test that a minimum and maximum no value could satisfy generate no rule and log why."""
        prop = {"name": "value", "physicalType": "STRING", "logicalTypeOptions": options}
        if logical_type:
            prop["logicalType"] = logical_type

        with caplog.at_level(logging.WARNING):
            rules = self._generate_range_rules(generator, prop)

        assert not rules
        assert f"Skipping range bounds on 'value': {reason}." in caplog.messages

    @pytest.mark.parametrize(
        "physical_type, options, reason",
        [
            ("INT", {"exclusiveMinimum": 5, "exclusiveMaximum": 6}, "no integer is greater than 5 and less than 6"),
            *[
                (alias, {"exclusiveMinimum": 5, "exclusiveMaximum": 6}, "no integer is greater than 5 and less than 6")
                for alias in ("INTEGER", "LONG", "SHORT", "BYTE")
            ],
            ("DECIMAL(10,0)", {"minimum": 0.5, "maximum": 0.9}, "no integer is at least 0.5 and at most 0.9"),
            (
                "DECIMAL(10)",
                {"exclusiveMinimum": 0, "exclusiveMaximum": 1},
                "no integer is greater than 0 and less than 1",
            ),
            (
                "DATE",
                {"exclusiveMinimum": "2024-01-01", "exclusiveMaximum": "2024-01-02"},
                "no date is greater than 2024-01-01 and less than 2024-01-02",
            ),
        ],
    )
    def test_range_with_no_whole_value_is_skipped_by_physical_type(
        self, generator, caplog, physical_type, options, reason
    ):
        """Test that a field without a logical type holds whole values by its physical type."""
        prop = {"name": "value", "physicalType": physical_type, "logicalTypeOptions": options}

        with caplog.at_level(logging.WARNING):
            rules = self._generate_range_rules(generator, prop, api_version="v3.1.0")

        assert not rules
        assert f"Skipping range bounds on 'value': {reason}." in caplog.messages

    @pytest.mark.parametrize(
        "logical_type, physical_type, options",
        [
            ("integer", "INT", {"exclusiveMinimum": 5, "exclusiveMaximum": 7}),
            ("integer", "INT", {"minimum": 5.5, "maximum": 6}),
            # A strict upper bound with a fraction leaves 5 in range
            ("integer", "INT", {"minimum": 5, "exclusiveMaximum": 5.5}),
            # A DECIMAL with a scale holds fractions
            (None, "DECIMAL(10,2)", {"minimum": 0.5, "maximum": 0.9}),
            # A bare NUMERIC can be another platform's type that holds any scale
            (None, "numeric", {"exclusiveMinimum": 0, "exclusiveMaximum": 1}),
            (None, "DECIMAL", {"exclusiveMinimum": 0, "exclusiveMaximum": 1}),
            ("number", "DOUBLE", {"exclusiveMinimum": 5, "exclusiveMaximum": 6}),
            ("date", "DATE", {"exclusiveMinimum": "2024-01-01", "exclusiveMaximum": "2024-01-03"}),
            ("timestamp", "TIMESTAMP", {"exclusiveMinimum": "2024-01-01", "exclusiveMaximum": "2024-01-02"}),
            (None, "DOUBLE", {"exclusiveMinimum": 5, "exclusiveMaximum": 6}),
        ],
    )
    def test_range_with_room_for_a_value_generates_rules(self, generator, caplog, logical_type, physical_type, options):
        """Test that bounds with a whole value between them, or on fields holding fractions or times, are kept."""
        prop = {"name": "value", "physicalType": physical_type, "logicalTypeOptions": options}
        if logical_type:
            prop["logicalType"] = logical_type

        with caplog.at_level(logging.WARNING):
            rules = self._generate_range_rules(generator, prop, api_version="v3.1.0")

        assert rules
        assert not [message for message in caplog.messages if message.startswith("Skipping range bounds")]

    @pytest.mark.parametrize("api_version", ["v3.0.2", "v3.1.0", "v3.2.0"])
    def test_range_bounds_are_the_same_in_every_odcs_version(self, generator, api_version):
        """Test that minimum and maximum mean the same in every supported ODCS version."""
        rules = self._generate_range_rules(
            generator,
            {"name": "qty", "physicalType": "INT", "logicalType": "integer", "logicalTypeOptions": {"minimum": 1}},
            api_version=api_version,
        )

        assert [r["check"] for r in rules] == [
            {"function": "is_not_less_than", "arguments": {"column": "qty", "limit": 1}}
        ]

    @pytest.mark.parametrize(
        "name, logical_type, physical_type, options, column, function, limits",
        [
            (
                "value",
                "date",
                "STRING",
                {"minimum": "2020-01-01"},
                "try_cast(value AS DATE)",
                "is_not_less_than",
                {"limit": "2020-01-01"},
            ),
            (
                "value",
                "date",
                "VARCHAR(10)",
                {"minimum": "2020-01-01", "maximum": "2030-12-31"},
                "try_cast(value AS DATE)",
                "is_in_range",
                {"min_limit": "2020-01-01", "max_limit": "2030-12-31"},
            ),
            (
                "value",
                "timestamp",
                "STRING",
                {"maximum": "2030-01-01"},
                per_value_timestamp("value"),
                "is_not_greater_than",
                {"limit": "2030-01-01T00:00:00+00:00"},
            ),
            (
                "value",
                "integer",
                "STRING",
                {"minimum": 0},
                "try_cast(value AS DECIMAL(38, 6))",
                "is_not_less_than",
                {"limit": 0},
            ),
            (
                "value",
                "number",
                "string",
                {"maximum": 1.5},
                "try_cast(value AS DOUBLE)",
                "is_not_greater_than",
                {"limit": 1.5},
            ),
            (
                "value",
                None,
                "CHAR(8)",
                {"minimum": "2020-01-01"},
                "try_cast(value AS DATE)",
                "is_not_less_than",
                {"limit": "2020-01-01"},
            ),
            (
                "value",
                None,
                "STRING",
                {"maximum": "2020-01-01T10:00:00"},
                per_value_timestamp("value"),
                "is_not_greater_than",
                {"limit": "2020-01-01T10:00:00+00:00"},
            ),
            (
                "value",
                None,
                "STRING",
                {"minimum": 0},
                "try_cast(value AS DECIMAL(38, 6))",
                "is_not_less_than",
                {"limit": 0},
            ),
            (
                "value",
                None,
                "STRING",
                {"maximum": 1.5},
                "try_cast(value AS DOUBLE)",
                "is_not_greater_than",
                {"limit": 1.5},
            ),
            (
                "value",
                "datetime",
                "STRING",
                {"minimum": "2020-01-01"},
                per_value_timestamp("value"),
                "is_not_less_than",
                {"limit": "2020-01-01T00:00:00+00:00"},
            ),
            ("value", "date", "DATE", {"minimum": "2020-01-01"}, "value", "is_not_less_than", {"limit": "2020-01-01"}),
            (
                "Päivämäärä",
                "date",
                "STRING",
                {"minimum": "2020-01-01"},
                "try_cast(`Päivämäärä` AS DATE)",
                "is_not_less_than",
                {"limit": "2020-01-01"},
            ),
            (
                "amount (usd)",
                "integer",
                "STRING",
                {"minimum": 0},
                "try_cast(`amount (usd)` AS DECIMAL(38, 6))",
                "is_not_less_than",
                {"limit": 0},
            ),
            (
                "v - (SELECT 1000)",
                "integer",
                "STRING",
                {"minimum": 0},
                "try_cast(`v - (SELECT 1000)` AS DECIMAL(38, 6))",
                "is_not_less_than",
                {"limit": 0},
            ),
        ],
    )
    def test_range_check_on_text_column_compares_try_cast(
        self, generator, name, logical_type, physical_type, options, column, function, limits
    ):
        """Test that a column stored as text is compared through try_cast, so a malformed value can't fail the run."""
        prop = {"name": name, "physicalType": physical_type, "logicalTypeOptions": options}
        if logical_type:
            prop["logicalType"] = logical_type

        rules = self._generate_range_rules(generator, prop)

        name_suffix = {
            "is_not_less_than": "below_minimum",
            "is_not_greater_than": "above_maximum",
            "is_in_range": "out_of_range",
        }[function]
        assert [(rule["check"], rule["name"]) for rule in rules] == [
            ({"function": function, "arguments": {"column": column, **limits}}, f"{name}_{name_suffix}")
        ]


class TestDataContractGeneratorRangeBoundValues(DataContractGeneratorTestBase):
    """Test how range bound values are read: integer limits, time zones and the kind a field takes."""

    @pytest.mark.parametrize(
        "value, warning",
        [
            (2**63, "Skipping maximum on 'value': '9223372036854775808' is outside the 64-bit integer range."),
            (-(2**63) - 1, "Skipping maximum on 'value': '-9223372036854775809' is outside the 64-bit integer range."),
            (
                10**309,
                "Skipping maximum on 'value': '10000000000000000000... (310 digits)' is outside the 64-bit integer range.",
            ),
        ],
    )
    def test_integer_bound_outside_64_bits_is_skipped_with_warning(self, generator, caplog, value, warning):
        """Test that an integer bound Spark can't take as a literal generates no rule and logs why."""
        prop = {
            "name": "value",
            "physicalType": "BIGINT",
            "logicalType": "integer",
            "logicalTypeOptions": {"maximum": value},
        }

        with caplog.at_level(logging.WARNING):
            rules = self._generate_range_rules(generator, prop)

        assert not rules
        assert warning in caplog.messages

    def test_largest_64_bit_integer_bound_is_kept(self, generator):
        """Test that the 64-bit integer limits themselves are valid bounds."""
        prop = {
            "name": "value",
            "physicalType": "BIGINT",
            "logicalType": "integer",
            "logicalTypeOptions": {"minimum": -(2**63), "maximum": 2**63 - 1},
        }

        rules = self._generate_range_rules(generator, prop)

        assert [rule["check"] for rule in rules] == [
            {
                "function": "is_in_range",
                "arguments": {"column": "value", "min_limit": -(2**63), "max_limit": 2**63 - 1},
            }
        ]

    @pytest.mark.parametrize(
        "physical_type, options, limits",
        [
            (
                "TIMESTAMP",
                {"minimum": "2024-01-01T10:00:00", "maximum": datetime.datetime(2024, 6, 30, 18, 0)},
                {
                    "min_limit": "2024-01-01T10:00:00+00:00",
                    "max_limit": "2024-06-30T18:00:00+00:00",
                },
            ),
            (
                "TIMESTAMP",
                {
                    "minimum": "2024-01-01T10:00:00",
                    "maximum": "2024-07-01T10:00:00",
                    "defaultTimezone": "Australia/Sydney",
                },
                {"min_limit": "2024-01-01T10:00:00+11:00", "max_limit": "2024-07-01T10:00:00+10:00"},
            ),
            (
                "TIMESTAMP",
                {"minimum": datetime.date(2024, 1, 1), "maximum": "2024-12-31"},
                {
                    "min_limit": "2024-01-01T00:00:00+00:00",
                    "max_limit": "2024-12-31T00:00:00+00:00",
                },
            ),
            (
                "TIMESTAMP",
                {"minimum": "2024-01-01T10:00:00+05:00", "maximum": "2024-01-01T06:00:00+00:00"},
                {"min_limit": "2024-01-01T10:00:00+05:00", "max_limit": "2024-01-01T06:00:00+00:00"},
            ),
            (
                "STRING",
                {"minimum": datetime.date(2024, 1, 1), "maximum": "2024-01-01T12:00:00"},
                {
                    "min_limit": "2024-01-01T00:00:00+00:00",
                    "max_limit": "2024-01-01T12:00:00+00:00",
                },
            ),
        ],
    )
    def test_timestamp_bounds_get_the_default_timezone_offset(self, generator, caplog, physical_type, options, limits):
        """Test that timestamp bounds without an offset are read in defaultTimezone (UTC by default), as ODCS says.

        A date bound becomes midnight in that zone, and bounds with different offsets are ordered as instants.
        """
        prop = {
            "name": "value",
            "physicalType": physical_type,
            "logicalType": "timestamp",
            "logicalTypeOptions": options,
        }

        with caplog.at_level(logging.WARNING):
            rules = self._generate_range_rules(generator, prop)

        column = per_value_timestamp("value") if physical_type == "STRING" else "value"
        assert [rule["check"] for rule in rules] == [
            {"function": "is_in_range", "arguments": {"column": column, **limits}}
        ]
        assert not [r for r in caplog.records if r.name == contract_rules_generator_module.__name__]

    @pytest.mark.parametrize(
        "options, reason",
        [
            (
                {"minimum": "2024-01-01T12:00:00", "maximum": datetime.date(2024, 1, 1)},
                "no value is at least 2024-01-01T12:00:00+00:00 and at most 2024-01-01T00:00:00+00:00",
            ),
            (
                {"minimum": "2024-01-01T10:00:00+00:00", "maximum": "2024-01-01T12:00:00+05:00"},
                "no value is at least 2024-01-01T10:00:00+00:00 and at most 2024-01-01T12:00:00+05:00",
            ),
        ],
    )
    def test_reversed_timestamp_bounds_are_found_across_kinds_and_offsets(self, generator, caplog, options, reason):
        """Test that a reversed range is found when it mixes a date with a timestamp, or two offsets."""
        prop = {"name": "value", "physicalType": "TIMESTAMP", "logicalType": "timestamp", "logicalTypeOptions": options}

        with caplog.at_level(logging.WARNING):
            rules = self._generate_range_rules(generator, prop)

        assert not rules
        assert f"Skipping range bounds on 'value': {reason}." in caplog.messages

    def test_unknown_default_timezone_skips_bounds_with_warning(self, generator, caplog):
        """Test that bounds whose defaultTimezone isn't a known time zone generate no rule and log why."""
        prop = {
            "name": "value",
            "physicalType": "TIMESTAMP",
            "logicalType": "timestamp",
            "logicalTypeOptions": {"minimum": "2024-01-01T00:00:00", "defaultTimezone": "Mars/Olympus_Mons"},
        }

        with caplog.at_level(logging.WARNING):
            rules = self._generate_range_rules(generator, prop)

        assert not rules
        assert "Skipping range bounds on 'value': unknown defaultTimezone 'Mars/Olympus_Mons'." in caplog.messages

    @pytest.mark.parametrize(
        "physical_type, options, check, warning",
        [
            ("DATE", {"minimum": 0}, None, "Skipping minimum on 'value': '0' is not a date or timestamp."),
            ("INT", {"minimum": "2024-01-01"}, None, "Skipping minimum on 'value': '2024-01-01' is not a number."),
            (
                "DECIMAL(10,2)",
                {"maximum": 9.99},
                {"function": "is_not_greater_than", "arguments": {"column": "value", "limit": "9.99"}},
                None,
            ),
            (
                "TIMESTAMP_NTZ",
                {"minimum": "2024-01-01"},
                {
                    "function": "is_not_less_than",
                    "arguments": {"column": "value", "limit": "TIMESTAMP_NTZ '2024-01-01 00:00:00'"},
                },
                None,
            ),
        ],
    )
    def test_field_without_logical_type_takes_bounds_of_its_physical_type(
        self, generator, caplog, physical_type, options, check, warning
    ):
        """Test that without a logical type, a bound of the wrong kind for the physical type is skipped with a warning.

        Spark can't compare a number with a DATE column (or a date with a numeric one), so such a rule would fail the run.
        """
        prop = {"name": "value", "physicalType": physical_type, "logicalTypeOptions": options}

        with caplog.at_level(logging.WARNING):
            rules = self._generate_range_rules(generator, prop)

        assert [rule["check"] for rule in rules] == ([check] if check else [])
        if warning:
            assert warning in caplog.messages

    @pytest.mark.parametrize(
        "logical_type, physical_type, options",
        [
            (None, "BOOLEAN", {"minimum": 0}),
            (None, "BINARY", {"maximum": 10}),
            (None, "VARIANT", {"maximum": 5}),
            (None, "ARRAY<INT>", {"minimum": 0}),
            (None, "MAP<STRING,INT>", {"maximum": 1}),
            (None, "STRUCT<a:INT>", {"minimum": 0}),
            ("integer", "GEOMETRY(4326)", {"minimum": 0}),
            (None, "FILE MANAGED", {"minimum": 0}),
            (None, "OBJECT", {"maximum": 1}),
            (None, "INTERVAL DAY", {"minimum": 0}),
            (None, "VOID", {"maximum": 1}),
        ],
    )
    def test_bounds_on_physical_type_without_order_are_skipped_with_warning(
        self, generator, caplog, logical_type, physical_type, options
    ):
        """Test that bounds on a column Spark can't compare with a range generate no rule, which would fail the run."""
        prop = {"name": "value", "physicalType": physical_type, "logicalTypeOptions": options}
        if logical_type:
            prop["logicalType"] = logical_type

        with caplog.at_level(logging.WARNING):
            rules = self._generate_range_rules(generator, prop)

        assert not rules
        assert (
            f"Skipping range bounds on 'value': physical type '{physical_type}' can't be compared with a range."
            in caplog.messages
        )

    @pytest.mark.parametrize(
        "physical_type, options, check",
        [
            ("INTEGER", {"minimum": 0}, {"function": "is_not_less_than", "arguments": {"column": "value", "limit": 0}}),
            (
                "NUMBER(10,2)",
                {"maximum": 9.5},
                {"function": "is_not_greater_than", "arguments": {"column": "value", "limit": 9.5}},
            ),
            (
                "TIMESTAMPTZ",
                {"minimum": "2024-01-01T00:00:00"},
                {
                    "function": "is_not_less_than",
                    "arguments": {"column": "value", "limit": "2024-01-01T00:00:00+00:00"},
                },
            ),
        ],
    )
    def test_bounds_on_another_platforms_physical_type_are_kept(self, generator, physical_type, options, check):
        """Test that a physical type DQX doesn't know, such as another platform's type name, keeps its bounds."""
        prop = {"name": "value", "physicalType": physical_type, "logicalTypeOptions": options}

        rules = self._generate_range_rules(generator, prop)

        assert [rule["check"] for rule in rules] == [check]

    @pytest.mark.parametrize(
        "prop, check",
        [
            # A timestamp written with a space instead of 'T' still has a time, so text compares as timestamps
            (
                {"physicalType": "STRING", "logicalTypeOptions": {"minimum": "2024-01-01 10:00:00"}},
                {
                    "function": "is_not_less_than",
                    "arguments": {"column": per_value_timestamp("value"), "limit": "2024-01-01T10:00:00+00:00"},
                },
            ),
            # Date bounds on a DATE column stay dates, without an offset
            (
                {"physicalType": "DATE", "logicalTypeOptions": {"minimum": "2024-01-01", "maximum": "2024-12-31"}},
                {
                    "function": "is_in_range",
                    "arguments": {"column": "value", "min_limit": "2024-01-01", "max_limit": "2024-12-31"},
                },
            ),
            # Equal inclusive bounds leave one value, so they aren't an empty range
            (
                {
                    "physicalType": "DATE",
                    "logicalType": "date",
                    "logicalTypeOptions": {"minimum": "2024-01-01", "maximum": "2024-01-01"},
                },
                {
                    "function": "is_in_range",
                    "arguments": {"column": "value", "min_limit": "2024-01-01", "max_limit": "2024-01-01"},
                },
            ),
        ],
    )
    def test_date_and_timestamp_bounds_keep_their_kind(self, generator, prop, check):
        """Test that a bound is a date or a timestamp by its value and column, and equal bounds still make a rule."""
        rules = self._generate_range_rules(generator, {"name": "value", **prop})

        assert [rule["check"] for rule in rules] == [check]

    def test_default_timezone_that_is_not_a_zone_name_skips_bounds_with_warning(self, generator, caplog):
        """Test that a defaultTimezone zoneinfo rejects outright, such as a path, is skipped like an unknown zone."""
        prop = {
            "name": "value",
            "physicalType": "TIMESTAMP",
            "logicalType": "timestamp",
            "logicalTypeOptions": {"minimum": "2024-01-01T00:00:00", "defaultTimezone": "../Europe/Paris"},
        }

        with caplog.at_level(logging.WARNING):
            rules = self._generate_range_rules(generator, prop)

        assert not rules
        assert "Skipping range bounds on 'value': unknown defaultTimezone '../Europe/Paris'." in caplog.messages

    @pytest.mark.parametrize(
        "physical_type, options",
        [
            ("TIMESTAMP", {"minimum": "0001-01-01", "defaultTimezone": "Asia/Tokyo"}),
            ("TIMESTAMP", {"maximum": "9999-12-31T23:00:00", "defaultTimezone": "America/Los_Angeles"}),
            ("TIMESTAMP_NTZ", {"minimum": "0001-01-01T00:00:00+05:00", "defaultTimezone": "Europe/Berlin"}),
        ],
    )
    def test_bounds_outside_the_utc_timestamp_range_are_skipped_with_warning(
        self, generator, caplog, physical_type, options
    ):
        """Test that a bound at the edge of the date range, outside it once read in UTC, skips the range, not the run."""
        prop = {
            "name": "value",
            "physicalType": physical_type,
            "logicalType": "timestamp",
            "logicalTypeOptions": options,
        }

        with caplog.at_level(logging.WARNING):
            rules = self._generate_range_rules(generator, prop)

        assert not rules
        assert "Skipping range bounds on 'value': a bound's UTC time is outside the years 1 to 9999." in caplog.messages

    @pytest.mark.parametrize(
        "physical_type, logical_type, options, column, limits",
        [
            ("BIGINT", "integer", {"maximum": 9007199254740993}, "value", {"limit": 9007199254740993}),
            # Integer text is compared as DECIMAL(38, 6), exact past 2^53, unlike DOUBLE
            (
                "STRING",
                "integer",
                {"maximum": 9007199254740992},
                "try_cast(value AS DECIMAL(38, 6))",
                {"limit": 9007199254740992},
            ),
            (
                "DECIMAL(20,18)",
                "number",
                {"minimum": -0.5, "maximum": 0.1},
                "value",
                {"min_limit": "-0.5", "max_limit": "0.1"},
            ),
        ],
    )
    def test_number_bounds_are_passed_as_written(self, generator, physical_type, logical_type, options, column, limits):
        """Test that number bounds keep their type, so the generated checks stay plain JSON."""
        prop = {
            "name": "value",
            "physicalType": physical_type,
            "logicalType": logical_type,
            "logicalTypeOptions": options,
        }

        rules = self._generate_range_rules(generator, prop)

        assert len(rules) == 1
        assert {key: repr(value) for key, value in rules[0]["check"]["arguments"].items()} == {
            key: repr(value) for key, value in {"column": column, **limits}.items()
        }
        assert json.loads(json.dumps(rules)) == rules

    @pytest.mark.parametrize(
        "options, function, limits",
        [
            ({"minimum": "2024-01-01T12:00:00"}, "is_not_less_than", {"limit": "TIMESTAMP_NTZ '2024-01-01 12:00:00'"}),
            (
                {"minimum": "2024-01-01T12:00:00+05:00"},
                "is_not_less_than",
                {"limit": "TIMESTAMP_NTZ '2024-01-01 07:00:00'"},
            ),
            (
                {
                    "minimum": "2024-01-01T09:00:00Z",
                    "maximum": "2024-07-01T18:00:00",
                    "defaultTimezone": "Australia/Sydney",
                },
                "is_in_range",
                {
                    "min_limit": "TIMESTAMP_NTZ '2024-01-01 20:00:00'",
                    "max_limit": "TIMESTAMP_NTZ '2024-07-01 18:00:00'",
                },
            ),
            (
                {"maximum": datetime.date(2024, 12, 31)},
                "is_not_greater_than",
                {"limit": "TIMESTAMP_NTZ '2024-12-31 00:00:00'"},
            ),
            (
                {"maximum": datetime.datetime(2024, 1, 1, 12, 0, 0, 123456)},
                "is_not_greater_than",
                {"limit": "TIMESTAMP_NTZ '2024-01-01 12:00:00.123456'"},
            ),
            (
                {"maximum": "2024-01-01T12:00:00.1"},
                "is_not_greater_than",
                {"limit": "TIMESTAMP_NTZ '2024-01-01 12:00:00.100000'"},
            ),
            (
                {"minimum": "2024-01-01T09:00:00.12Z", "defaultTimezone": "Australia/Sydney"},
                "is_not_less_than",
                {"limit": "TIMESTAMP_NTZ '2024-01-01 20:00:00.120000'"},
            ),
            # A wall-clock bound in a daylight saving gap is kept as written, not moved to 03:30
            (
                {"minimum": "2024-03-10T02:30:00", "defaultTimezone": "America/New_York"},
                "is_not_less_than",
                {"limit": "TIMESTAMP_NTZ '2024-03-10 02:30:00'"},
            ),
        ],
    )
    def test_timestamp_ntz_bounds_are_wall_clock_literals(self, generator, caplog, options, function, limits):
        """Test that a TIMESTAMP_NTZ column's bounds are TIMESTAMP_NTZ literals of their wall-clock time in defaultTimezone.

        Spark compares a TIMESTAMP_NTZ column with such a limit as wall-clock time, so the session time zone doesn't
        change the result, as it does with a timestamp limit.
        """
        prop = {
            "name": "value",
            "physicalType": "TIMESTAMP_NTZ",
            "logicalType": "timestamp",
            "logicalTypeOptions": options,
        }

        with caplog.at_level(logging.WARNING):
            rules = self._generate_range_rules(generator, prop)

        assert [rule["check"] for rule in rules] == [{"function": function, "arguments": {"column": "value", **limits}}]
        assert not [r for r in caplog.records if r.name == contract_rules_generator_module.__name__]

    def test_reversed_timestamp_ntz_bounds_are_skipped_with_warning(self, generator, caplog):
        """Test that reversed bounds on a TIMESTAMP_NTZ column are found before they become literals."""
        prop = {
            "name": "value",
            "physicalType": "TIMESTAMP_NTZ",
            "logicalType": "timestamp",
            "logicalTypeOptions": {"minimum": "2024-01-01T12:00:00", "maximum": "2024-01-01T10:00:00"},
        }

        with caplog.at_level(logging.WARNING):
            rules = self._generate_range_rules(generator, prop)

        assert not rules
        assert (
            "Skipping range bounds on 'value': "
            "no value is at least 2024-01-01 12:00:00 and at most 2024-01-01 10:00:00." in caplog.messages
        )

    def test_timestamp_ntz_bounds_reversed_by_daylight_saving_are_skipped_with_warning(self, generator, caplog):
        """Test that bounds in order as instants but reversed as wall-clock times (a DST fall-back) are skipped."""
        prop = {
            "name": "value",
            "physicalType": "TIMESTAMP_NTZ",
            "logicalType": "timestamp",
            "logicalTypeOptions": {
                # 05:30 UTC and 06:15 UTC, but 01:30 and 01:15 on the New York wall clock
                "minimum": "2024-11-03T01:30:00-04:00",
                "maximum": "2024-11-03T01:15:00-05:00",
                "defaultTimezone": "America/New_York",
            },
        }

        with caplog.at_level(logging.WARNING):
            rules = self._generate_range_rules(generator, prop)

        assert not rules
        assert (
            "Skipping range bounds on 'value': "
            "no value is at least 2024-11-03 01:30:00 and at most 2024-11-03 01:15:00." in caplog.messages
        )

    @pytest.mark.parametrize(
        "options, column, limits",
        [
            (
                {"minimum": "2024-01-01T12:00:00", "timezone": False, "defaultTimezone": "America/New_York"},
                "try_cast(value AS TIMESTAMP_NTZ)",
                {"limit": "TIMESTAMP_NTZ '2024-01-01 12:00:00'"},
            ),
            (
                {"minimum": "2024-01-01T12:00:00+00:00", "timezone": False, "defaultTimezone": "America/New_York"},
                "try_cast(value AS TIMESTAMP_NTZ)",
                {"limit": "TIMESTAMP_NTZ '2024-01-01 07:00:00'"},
            ),
            (
                {"minimum": "2024-01-01T12:00:00", "timezone": True},
                "try_cast(value AS TIMESTAMP_LTZ)",
                {"limit": "2024-01-01T12:00:00+00:00"},
            ),
            (
                {"minimum": "2024-01-01T12:00:00"},
                per_value_timestamp("value"),
                {"limit": "2024-01-01T12:00:00+00:00"},
            ),
            (
                {"minimum": "2024-01-01T12:00:00", "defaultTimezone": "Asia/Tokyo"},
                per_value_timestamp("value", "Asia/Tokyo"),
                {"limit": "2024-01-01T12:00:00+09:00"},
            ),
        ],
    )
    def test_text_timestamps_without_time_zone_compare_as_wall_clock(self, generator, options, column, limits):
        """Test that text timestamps the contract says have no time zone are cast to TIMESTAMP_NTZ.

        They are wall-clock times in defaultTimezone, like a TIMESTAMP_NTZ column, so they compare with wall-clock
        literals. Otherwise TIMESTAMP_LTZ reads an offset in the value.
        """
        prop = {"name": "value", "physicalType": "STRING", "logicalType": "timestamp", "logicalTypeOptions": options}

        rules = self._generate_range_rules(generator, prop)

        assert [rule["check"] for rule in rules] == [
            {"function": "is_not_less_than", "arguments": {"column": column, **limits}}
        ]

    def test_unquoted_yaml_bounds_load_as_dates_timestamps_and_numbers(self, generator):
        """Test bounds written unquoted in a YAML contract, as the loader types them: date, datetime and number."""
        contract_yaml = """
apiVersion: v3.1.0
kind: DataContract
id: unquoted-bounds
name: Unquoted bounds
version: 1.0.0
status: active
schema:
  - name: events
    physicalType: table
    properties:
      - name: event_date
        logicalType: date
        physicalType: DATE
        logicalTypeOptions:
          minimum: 2020-01-01
      - name: event_ts
        logicalType: timestamp
        physicalType: TIMESTAMP
        logicalTypeOptions:
          minimum: 2020-01-01
          maximum: 2030-01-01T00:00:00Z
      - name: amount
        logicalType: number
        physicalType: DOUBLE
        logicalTypeOptions:
          minimum: 0
          maximum: 1500.5
"""
        with tempfile.NamedTemporaryFile("w", suffix=".yaml", delete=False) as contract_file:
            contract_file.write(contract_yaml)
        try:
            rules = generator.generate_rules_from_contract(
                contract_file=contract_file.name, process_text_rules=False, generate_schema_validation=False
            )
        finally:
            os.unlink(contract_file.name)

        assert json.loads(json.dumps(rules)) == rules  # YAML dates are passed as ISO text, so the rules stay JSON
        assert [(rule["name"], rule["check"]) for rule in rules] == [
            (
                "event_date_below_minimum",
                {
                    "function": "is_not_less_than",
                    "arguments": {"column": "event_date", "limit": "2020-01-01"},
                },
            ),
            (
                "event_ts_out_of_range",
                {
                    "function": "is_in_range",
                    "arguments": {
                        "column": "event_ts",
                        "min_limit": "2020-01-01T00:00:00+00:00",
                        "max_limit": "2030-01-01T00:00:00+00:00",
                    },
                },
            ),
            (
                "amount_out_of_range",
                {"function": "is_in_range", "arguments": {"column": "amount", "min_limit": 0, "max_limit": 1500.5}},
            ),
        ]


class TestDataContractGeneratorRangeBoundTypes(DataContractGeneratorTestBase):
    """Test how range checks read a field's types: formats, type aliases, mismatches and decimal columns."""

    @pytest.mark.parametrize(
        "logical_type, options, column",
        [
            ("date", {"format": "dd/MM/yyyy"}, "CAST(try_to_timestamp(value, 'dd/MM/yyyy') AS DATE)"),
            (
                "timestamp",
                {"format": "yyyy-MM-dd HH:mm"},
                "convert_timezone('UTC', current_timezone(), "
                "CAST(try_to_timestamp(value, 'yyyy-MM-dd HH:mm') AS TIMESTAMP_NTZ))",
            ),
            (
                "timestamp",
                {"format": "yyyy-MM-dd'T'HH:mmXXX"},
                "try_to_timestamp(value, 'yyyy-MM-dd\\'T\\'HH:mmXXX')",
            ),
            (
                "timestamp",
                {"format": "yyyy-MM-dd'Z'HH:mm", "defaultTimezone": "Asia/Tokyo"},
                "convert_timezone('Asia/Tokyo', current_timezone(), "
                "CAST(try_to_timestamp(value, 'yyyy-MM-dd\\'Z\\'HH:mm') AS TIMESTAMP_NTZ))",
            ),
            (
                "timestamp",
                {"format": "yyyy-MM-dd HH:mm", "timezone": False},
                "CAST(try_to_timestamp(value, 'yyyy-MM-dd HH:mm') AS TIMESTAMP_NTZ)",
            ),
            (
                "timestamp",
                {"format": "yyyy-MM-dd HH:mm", "timezone": True},
                "try_to_timestamp(value, 'yyyy-MM-dd HH:mm')",
            ),
            ("date", {"format": "%d/%m/%Y"}, "try_cast(value AS DATE)"),
            *[
                (
                    "timestamp",
                    {"format": f"yyyy-MM-dd HH:mm {letter}"},
                    f"try_to_timestamp(value, 'yyyy-MM-dd HH:mm {letter}')",
                )
                for letter in ("X", "x", "Z", "O", "VV", "z")
            ],
        ],
    )
    def test_text_dates_and_timestamps_are_parsed_with_their_format(self, generator, logical_type, options, column):
        """Test that text in the field's format is parsed with it, so the bound applies to those values too.

        A quoted literal in the pattern (e.g. 'Z') isn't an offset, and a strftime pattern is ignored, as for the format
        rule.
        """
        prop = {
            "name": "value",
            "physicalType": "STRING",
            "logicalType": logical_type,
            "logicalTypeOptions": {"minimum": "2020-01-01", **options},
        }

        rules = self._generate_range_rules(generator, prop)

        assert [rule["check"]["arguments"]["column"] for rule in rules] == [column]

    @pytest.mark.parametrize(
        "logical_type, physical_type, options, warning",
        [
            (
                "integer",
                "DATE",
                {"minimum": 0},
                "Skipping range bounds on 'value': logical type 'integer' takes number bounds, "
                "but physical type 'DATE' holds dates or timestamps.",
            ),
            (
                "date",
                "INT",
                {"minimum": "2020-01-01"},
                "Skipping range bounds on 'value': logical type 'date' takes date or timestamp bounds, "
                "but physical type 'INT' holds numbers.",
            ),
            *[
                (
                    "date",
                    physical_type,
                    {"minimum": "2020-01-01"},
                    "Skipping range bounds on 'value': logical type 'date' takes date or timestamp bounds, "
                    f"but physical type '{physical_type}' holds numbers.",
                )
                for physical_type in ("NUMERIC(10,2)", "DEC(10,2)", "LONG", "DECFLOAT")
            ],
            (
                "integer",
                "TIMESTAMP_LTZ",
                {"minimum": 0},
                "Skipping range bounds on 'value': logical type 'integer' takes number bounds, "
                "but physical type 'TIMESTAMP_LTZ' holds dates or timestamps.",
            ),
        ],
    )
    def test_logical_and_physical_types_that_disagree_are_skipped_with_warning(
        self, generator, caplog, logical_type, physical_type, options, warning
    ):
        """Test that a bound Spark can't compare with the column, whatever the logical type says, generates no rule."""
        prop = {
            "name": "value",
            "physicalType": physical_type,
            "logicalType": logical_type,
            "logicalTypeOptions": options,
        }

        with caplog.at_level(logging.WARNING):
            rules = self._generate_range_rules(generator, prop)

        assert not rules
        assert warning in caplog.messages

    @pytest.mark.parametrize(
        "physical_type, options, check, warning",
        [
            ("LONG", {"minimum": "2024-01-01"}, None, "Skipping minimum on 'value': '2024-01-01' is not a number."),
            ("TIMESTAMP_LTZ", {"minimum": 5}, None, "Skipping minimum on 'value': '5' is not a date or timestamp."),
            (
                "TIMESTAMP_LTZ",
                {"minimum": "2024-01-01"},
                {
                    "function": "is_not_less_than",
                    "arguments": {"column": "value", "limit": "2024-01-01T00:00:00+00:00"},
                },
                None,
            ),
            *[
                (
                    alias,
                    {"minimum": 0},
                    {"function": "is_not_less_than", "arguments": {"column": "value", "limit": 0}},
                    None,
                )
                for alias in ("INTEGER", "SHORT", "BYTE", "REAL")
            ],
        ],
    )
    def test_databricks_type_aliases_take_the_bounds_of_their_type(
        self, generator, caplog, physical_type, options, check, warning
    ):
        """Test that without a logical type, TIMESTAMP_LTZ and the type aliases (LONG, INTEGER, ...) are recognised."""
        prop = {"name": "value", "physicalType": physical_type, "logicalTypeOptions": options}

        with caplog.at_level(logging.WARNING):
            rules = self._generate_range_rules(generator, prop)

        assert [rule["check"] for rule in rules] == ([check] if check else [])
        if warning:
            assert warning in caplog.messages

    def test_date_field_on_a_timestamp_column_gets_an_offset(self, generator):
        """Test that a date field stored in a TIMESTAMP column compares as timestamps, whatever the session time zone."""
        prop = {
            "name": "value",
            "physicalType": "TIMESTAMP",
            "logicalType": "date",
            "logicalTypeOptions": {"minimum": "2024-01-01"},
        }

        rules = self._generate_range_rules(generator, prop)

        assert [rule["check"] for rule in rules] == [
            {"function": "is_not_less_than", "arguments": {"column": "value", "limit": "2024-01-01T00:00:00+00:00"}}
        ]

    @pytest.mark.parametrize(
        "physical_type, options, limits",
        [
            ("NUMERIC(20,18)", {"maximum": 0.1}, {"limit": "0.1"}),
            ("DEC(10,2)", {"minimum": -2.5, "maximum": 99.99}, {"min_limit": "-2.5", "max_limit": "99.99"}),
            ("DECIMAL(20,10)", {"maximum": 1e-07}, {"limit": "0.0000001"}),
            ("DECIMAL(10,0)", {"minimum": 5}, {"limit": 5}),
            ("DECIMAL(38,0)", {"maximum": 1e40}, {"limit": 1e40}),
            # Beyond 38 digits with the column's own, Spark would round the literal, so it stays a float
            ("DECIMAL(10,2)", {"minimum": 1e-35}, {"limit": 1e-35}),
            ("DECIMAL(38,37)", {"maximum": 1e-37}, {"limit": "0.0000000000000000000000000000000000001"}),
            ("DECIMAL(38,38)", {"maximum": 1e-38}, {"limit": 1e-38}),
            ("DOUBLE", {"maximum": 0.1}, {"limit": 0.1}),
            # DECFLOAT (Beta) is compared with a float limit as a double too; it holds up to 34 significant digits
            ("DECFLOAT", {"maximum": 0.1}, {"limit": "0.1"}),
            ("DECFLOAT(16)", {"minimum": 1e-35}, {"limit": "0.00000000000000000000000000000000001"}),
            # Beyond a decimal literal's 38 digits, a DECFLOAT bound is a DECFLOAT literal, still exact
            ("DECFLOAT", {"maximum": 1e40}, {"limit": "CAST('1e+40' AS DECFLOAT)"}),
            # A bare DECIMAL is DECIMAL(10, 0)
            ("DECIMAL", {"maximum": 0.1}, {"limit": "0.1"}),
        ],
    )
    def test_float_bounds_on_decimal_columns_are_exact_decimal_text(self, generator, physical_type, options, limits):
        """Test that a float bound on a DECIMAL column is passed as decimal text, which Spark compares exactly.

        As a float limit, Spark compares the column as a double, so 0.100000000000000001 would equal 0.1. Integers and
        numbers beyond 38 digits stay as they are, and other columns keep float bounds.
        """
        prop = {"name": "value", "physicalType": physical_type, "logicalType": "number", "logicalTypeOptions": options}

        rules = self._generate_range_rules(generator, prop)

        assert [rule["check"]["arguments"] for rule in rules] == [{"column": "value", **limits}]

    @pytest.mark.parametrize("zone", ["America", "utc", "Factory", "posix/Europe/London", "A" * 5000])
    def test_default_timezone_must_be_an_exact_zone_name(self, generator, caplog, zone):
        """Test that a defaultTimezone Spark wouldn't accept is skipped with one warning instead of failing.

        A directory of the time zone database (America), a name a case-insensitive file system accepts (utc), or a
        very long name must not stop rule generation, and the rules mustn't depend on the host's file system.
        """
        prop = {
            "name": "value",
            "physicalType": "TIMESTAMP",
            "logicalType": "timestamp",
            "logicalTypeOptions": {"minimum": "2024-01-01T00:00:00", "defaultTimezone": zone},
        }

        with caplog.at_level(logging.WARNING):
            rules = self._generate_range_rules(generator, prop)

        assert not rules
        shown = zone if len(zone) <= 60 else f"{zone[:57]}..."
        assert f"Skipping range bounds on 'value': unknown defaultTimezone '{shown}'." in caplog.messages

    def test_reserved_word_column_is_back_quoted(self, generator):
        """Test that a column named like a SQL keyword is back-quoted, so the text cast parses."""
        prop = {
            "name": "order",
            "physicalType": "STRING",
            "logicalType": "integer",
            "logicalTypeOptions": {"minimum": 0},
        }

        rules = self._generate_range_rules(generator, prop)

        assert [(rule["name"], rule["check"]["arguments"]["column"]) for rule in rules] == [
            ("order_below_minimum", "try_cast(`order` AS DECIMAL(38, 6))")
        ]

    @pytest.mark.parametrize("physical_type", ["TIME", "TIME(3)"])
    @pytest.mark.parametrize("options", [{"minimum": 0}, {"minimum": "2024-01-01T08:00:00"}])
    def test_bounds_on_a_time_column_are_skipped_with_warning(self, generator, caplog, physical_type, options):
        """Test that bounds on a TIME column are skipped, as for logicalType time: Spark can't compare TIME with a
        number or a timestamp, so the rule would fail the run."""
        prop = {"name": "value", "physicalType": physical_type, "logicalTypeOptions": options}

        with caplog.at_level(logging.WARNING):
            rules = self._generate_range_rules(generator, prop)

        assert not rules
        assert "Skipping range bounds on 'value': range bounds on time fields aren't supported yet." in caplog.messages

    @pytest.mark.parametrize(
        "logical_type, physical_type, options",
        [
            ("date", "DATE", {"minimum": "2024-01-01T10:00:00"}),
            ("timestamp", "DATE", {"maximum": "2024-01-01T10:00:00Z"}),
            ("date", "STRING", {"minimum": "2024-01-01T10:00"}),
            (None, "DATE", {"minimum": "2024-01-01 10:00:00"}),
            # A date-only bound on a timestamp field becomes a timestamp, compared with the dates at session midnight
            ("timestamp", "DATE", {"minimum": "2024-01-01"}),
            ("datetime", "DATE", {"maximum": "2024-12-31"}),
        ],
    )
    def test_time_of_day_bounds_on_a_date_column_are_skipped_with_warning(
        self, generator, caplog, logical_type, physical_type, options
    ):
        """Test that bounds with a time of day on a column compared as dates are skipped.

        Spark would compare the dates as midnight in the session time zone, so the result would depend on it.
        """
        prop = {"name": "value", "physicalType": physical_type, "logicalTypeOptions": options}
        if logical_type:
            prop["logicalType"] = logical_type

        with caplog.at_level(logging.WARNING):
            rules = self._generate_range_rules(generator, prop)

        assert not rules
        assert (
            "Skipping range bounds on 'value': the column holds dates, but the bounds compare as timestamps."
            in caplog.messages
        )

    @pytest.mark.parametrize(
        "logical_type, physical_type, options",
        [
            ("string", "STRING", {"minLength": 1}),
            ("time", "STRING", {"format": "HH:mm:ss"}),
            ("boolean", "BOOLEAN", {}),
        ],
    )
    def test_fields_without_range_bounds_log_no_range_warning(
        self, generator, caplog, logical_type, physical_type, options
    ):
        """Test that a field whose logicalTypeOptions have no range bounds logs nothing about range bounds."""
        prop = {"name": "value", "physicalType": physical_type, "logicalType": logical_type}
        if options:
            prop["logicalTypeOptions"] = options

        with caplog.at_level(logging.WARNING):
            self._generate_range_rules(generator, prop)

        assert not [message for message in caplog.messages if "range bounds" in message]

    def test_utc_default_needs_no_time_zone_database(self, generator, caplog, monkeypatch):
        """Test that timestamp bounds without defaultTimezone work on a host without a time zone database (tzdata)."""

        def no_time_zone_database(key):
            raise contract_rules_generator_module.zoneinfo.ZoneInfoNotFoundError(key)

        monkeypatch.setattr(contract_rules_generator_module.zoneinfo, "ZoneInfo", no_time_zone_database)
        prop = {
            "name": "value",
            "physicalType": "TIMESTAMP",
            "logicalType": "timestamp",
            "logicalTypeOptions": {"minimum": "2024-01-01T10:00:00"},
        }

        with caplog.at_level(logging.WARNING):
            rules = self._generate_range_rules(generator, prop)

        assert [rule["check"]["arguments"] for rule in rules] == [
            {"column": "value", "limit": "2024-01-01T10:00:00+00:00"}
        ]
        assert not [r for r in caplog.records if r.name == contract_rules_generator_module.__name__]


class TestDataContractGeneratorQualityAndLengthConstraints(DataContractGeneratorTestBase):
    """Test explicit quality checks and length constraints."""

    def test_explicit_dqx_quality_check_detection(self, generator):
        """Test that explicit DQX quality checks are correctly identified."""
        contract_dict = self.create_contract_with_quality(
            property_name="data",
            logical_type="string",
            quality_checks=[
                # DQX custom check
                {
                    "type": "custom",
                    "engine": "dqx",
                    "implementation": {
                        "check": {"function": "is_not_null", "arguments": {"column": "data"}},
                    },
                },
                # Non-DQX custom check (should be ignored)
                {
                    "type": "custom",
                    "engine": "some_other_engine",
                    "implementation": {"some": "config"},
                },
            ],
        )

        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            rules = generator.generate_rules_from_contract(
                contract_file=temp_path,
                generate_predefined_rules=False,
                process_text_rules=False,
            )

            # Should have 1 explicit rule (the DQX one) plus schema validation
            explicit = [r for r in rules if r.get("user_metadata", {}).get("rule_type") == "explicit"]
            assert len(explicit) == 1, f"Should only extract one DQX explicit rule, got {len(explicit)}"
            assert explicit[0]["check"]["function"] == "is_not_null"

        finally:
            os.unlink(temp_path)

    def test_explicit_rule_carries_dimension_description_and_custom_properties(self, generator):
        """Quality-entry dimension/description/customProperties land in user_metadata."""
        contract_dict = self.create_contract_with_quality(
            property_name="data",
            logical_type="string",
            quality_checks=[
                {
                    "type": "custom",
                    "engine": "dqx",
                    "dimension": "timeliness",
                    "description": "Data must not be in the future",
                    "customProperties": [
                        {"property": "businessTerm", "value": "Reading freshness"},
                        {"property": "passThreshold", "value": 100},
                        {"property": "sourceRuleId", "value": "GAME_00003"},
                        {"property": "row_filter", "value": "region = 'EU'"},
                        {"property": "steward", "value": "owner@example.com"},
                    ],
                    "implementation": {
                        "name": "data_not_future",
                        "check": {"function": "is_not_null", "arguments": {"column": "data"}},
                    },
                },
            ],
        )
        # Contract-level team steward/owner is the fallback when a quality entry has none.
        contract_dict["team"] = [{"username": "team-steward@example.com", "role": "steward"}]

        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            rules = generator.generate_rules_from_contract(
                contract_file=temp_path,
                generate_predefined_rules=False,
                process_text_rules=False,
            )
        finally:
            os.unlink(temp_path)

        explicit = [r for r in rules if r.get("user_metadata", {}).get("rule_type") == "explicit"]
        assert len(explicit) == 1
        metadata = explicit[0]["user_metadata"]

        assert metadata["dimension"] == "timeliness"
        assert metadata["description"] == "Data must not be in the future"
        assert metadata["businessTerm"] == "Reading freshness"
        # user_metadata is a string map, so non-string values are stringified.
        assert metadata["passThreshold"] == "100"
        assert metadata["sourceRuleId"] == "GAME_00003"
        assert "row_filter" not in metadata
        assert "steward" not in metadata
        assert "owner" not in metadata
        assert explicit[0]["filter"] == "region = 'EU'"
        # Quality customProperty steward wins over contract team; emitted as top-level owner.
        assert explicit[0]["owner"] == "owner@example.com"
        # Provenance keys still present and unchanged.
        assert metadata["schema"] == "test_table"
        assert metadata["field"] == "data"

    def test_contract_team_owner_applied_when_quality_has_none(self, generator):
        """ODCS team members with role steward become the rule owner."""
        contract_dict = self.create_contract_with_quality(
            property_name="data",
            logical_type="string",
            quality_checks=[
                {
                    "type": "custom",
                    "engine": "dqx",
                    "implementation": {
                        "name": "data_not_null",
                        "check": {"function": "is_not_null", "arguments": {"column": "data"}},
                    },
                },
            ],
        )
        contract_dict["team"] = [
            {"username": "viewer@example.com", "role": "viewer"},
            {"username": "steward@example.com", "role": "data steward"},
        ]

        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            rules = generator.generate_rules_from_contract(
                contract_file=temp_path,
                generate_predefined_rules=False,
                process_text_rules=False,
            )
            explicit = [r for r in rules if r.get("user_metadata", {}).get("rule_type") == "explicit"]
            assert len(explicit) == 1
            assert explicit[0]["owner"] == "steward@example.com"
        finally:
            os.unlink(temp_path)

    def test_custom_properties_cannot_overwrite_provenance_or_dimension(self, generator):
        """Provenance keys are generator-owned; first-class dimension beats a custom property."""
        contract_dict = self.create_contract_with_quality(
            property_name="data",
            logical_type="string",
            quality_checks=[
                {
                    "type": "custom",
                    "engine": "dqx",
                    "dimension": "completeness",
                    "customProperties": [
                        {"property": "schema", "value": "spoofed_schema"},
                        {"property": "rule_type", "value": "spoofed_type"},
                        {"property": "contract_id", "value": "urn:spoofed"},
                        {"property": "dimension", "value": "spoofed_dimension"},
                    ],
                    "implementation": {
                        "name": "data_not_null",
                        "check": {"function": "is_not_null", "arguments": {"column": "data"}},
                    },
                },
            ],
        )

        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            rules = generator.generate_rules_from_contract(
                contract_file=temp_path,
                generate_predefined_rules=False,
                process_text_rules=False,
            )
            metadata = [r for r in rules if r.get("user_metadata", {}).get("rule_type") == "explicit"][0][
                "user_metadata"
            ]

            assert metadata["schema"] == "test_table"
            assert metadata["rule_type"] == "explicit"
            assert metadata["contract_id"] != "urn:spoofed"
            assert metadata["dimension"] == "completeness"
        finally:
            os.unlink(temp_path)

    def test_explicit_rule_without_quality_annotations_keeps_provenance_only(self, generator):
        """A bare quality entry still yields exactly the provenance metadata."""
        contract_dict = self.create_contract_with_quality(
            property_name="data",
            logical_type="string",
            quality_checks=[
                {
                    "type": "custom",
                    "engine": "dqx",
                    "implementation": {
                        "name": "data_not_null",
                        "check": {"function": "is_not_null", "arguments": {"column": "data"}},
                    },
                },
            ],
        )

        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            rules = generator.generate_rules_from_contract(
                contract_file=temp_path,
                generate_predefined_rules=False,
                process_text_rules=False,
            )
            metadata = [r for r in rules if r.get("user_metadata", {}).get("rule_type") == "explicit"][0][
                "user_metadata"
            ]

            assert "dimension" not in metadata
            assert "description" not in metadata
        finally:
            os.unlink(temp_path)

    def test_non_dqx_custom_quality_checks_ignored(self, generator):
        """Test that custom quality checks with non-dqx engines are ignored."""
        contract_dict = self.create_contract_with_quality(
            property_name="data",
            logical_type="string",
            quality_checks=[
                {
                    "type": "custom",
                    "engine": "soda",  # Non-DQX engine
                    "implementation": {"checks": ["row_count > 0"]},
                },
                {
                    "type": "custom",
                    "engine": "great_expectations",  # Non-DQX engine
                    "implementation": {"expectation": "expect_column_values_to_not_be_null"},
                },
            ],
        )

        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            rules = generator.generate_rules_from_contract(
                contract_file=temp_path,
                generate_predefined_rules=False,
                process_text_rules=False,
            )

            # Should generate no explicit rules; only schema_validation is present
            explicit = [r for r in rules if r.get("user_metadata", {}).get("rule_type") == "explicit"]
            assert len(explicit) == 0, "Should ignore non-DQX custom quality checks"
            assert len(get_schema_validation_rules(rules)) == 1

        finally:
            os.unlink(temp_path)

    def test_minimum_and_maximum_together(self, generator):
        """Test that field with both minimum and maximum generates is_in_range rule."""
        contract_dict = self.create_basic_contract(
            properties=[
                {
                    "name": "age",
                    "physicalType": "INT",
                    "logicalType": "integer",
                    "logicalTypeOptions": {
                        "minimum": 0,
                        "maximum": 120,
                    },
                }
            ]
        )

        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            rules = generator.generate_rules_from_contract(
                contract_file=temp_path, generate_predefined_rules=True, process_text_rules=False
            )

            # Should generate is_in_range rule when both min and max are present
            rule_functions = [rule["check"]["function"] for rule in rules]
            assert "is_in_range" in rule_functions, "Should have is_in_range rule"

            # Verify both limits are set
            range_rule = next(r for r in rules if r["check"]["function"] == "is_in_range")
            assert range_rule["check"]["arguments"]["min_limit"] == 0
            assert range_rule["check"]["arguments"]["max_limit"] == 120

        finally:
            os.unlink(temp_path)

    def test_min_length_only(self, generator):
        """Test that field with only minLength generates sql_expression rule."""
        contract_dict = self.create_basic_contract(
            properties=[
                {
                    "name": "code",
                    "physicalType": "STRING",
                    "logicalType": "string",
                    "logicalTypeOptions": {
                        "minLength": 5,
                    },
                }
            ]
        )

        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            rules = generator.generate_rules_from_contract(
                contract_file=temp_path, generate_predefined_rules=True, process_text_rules=False
            )

            # Should generate sql_expression rule for minLength
            rule_functions = [rule["check"]["function"] for rule in rules]
            assert "sql_expression" in rule_functions, "Should have sql_expression rule for minLength"

            # Verify the length rule
            length_rule = next(r for r in rules if "too_short" in r["name"])
            assert length_rule["check"]["function"] == "sql_expression"
            assert "LENGTH(code) >= 5" in length_rule["check"]["arguments"]["expression"]

        finally:
            os.unlink(temp_path)

    def test_max_length_only(self, generator):
        """Test that field with only maxLength generates sql_expression rule."""
        contract_dict = self.create_basic_contract(
            properties=[
                {
                    "name": "description",
                    "physicalType": "STRING",
                    "logicalType": "string",
                    "logicalTypeOptions": {
                        "maxLength": 200,
                    },
                }
            ]
        )

        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            rules = generator.generate_rules_from_contract(
                contract_file=temp_path, generate_predefined_rules=True, process_text_rules=False
            )

            # Should generate sql_expression rule for maxLength
            rule_functions = [rule["check"]["function"] for rule in rules]
            assert "sql_expression" in rule_functions, "Should have sql_expression rule for maxLength"

            # Verify the length rule
            length_rule = next(r for r in rules if "too_long" in r["name"])
            assert length_rule["check"]["function"] == "sql_expression"
            assert "LENGTH(description) <= 200" in length_rule["check"]["arguments"]["expression"]

        finally:
            os.unlink(temp_path)

    def test_min_and_max_length_together(self, generator):
        """Test that field with both minLength and maxLength generates a sql_expression rule."""
        contract_dict = self.create_basic_contract(
            properties=[
                {
                    "name": "postal_code",
                    "physicalType": "STRING",
                    "logicalType": "string",
                    "logicalTypeOptions": {
                        "minLength": 5,
                        "maxLength": 10,
                    },
                }
            ]
        )

        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            rules = generator.generate_rules_from_contract(
                contract_file=temp_path, generate_predefined_rules=True, process_text_rules=False
            )

            # Should generate one combined sql_expression rule for both min and max
            length_rule = next(r for r in rules if "invalid_length" in r["name"])
            assert length_rule["check"]["function"] == "sql_expression"
            expression = length_rule["check"]["arguments"]["expression"]

            # Verify both min and max length are checked
            assert "LENGTH(postal_code) >= 5" in expression
            assert "LENGTH(postal_code) <= 10" in expression

        finally:
            os.unlink(temp_path)

    def test_min_items_only(self, generator):
        """Test that array field with only minItems generates sql_expression rule."""
        contract_dict = self.create_basic_contract(
            properties=[
                {
                    "name": "tags",
                    "physicalType": "ARRAY<STRING>",
                    "logicalType": "array",
                    "logicalTypeOptions": {
                        "minItems": 2,
                    },
                }
            ]
        )

        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            rules = generator.generate_rules_from_contract(
                contract_file=temp_path, generate_predefined_rules=True, process_text_rules=False
            )

            # Verify the array size rule
            size_rule = next(r for r in rules if "too_few_items" in r["name"])
            assert size_rule["check"]["function"] == "sql_expression"
            assert size_rule["criticality"] == "error"
            assert size_rule["user_metadata"]["dimension"] == "validity"
            assert size_rule["check"]["arguments"]["expression"] == "tags IS NULL OR size(tags) >= 2"

        finally:
            os.unlink(temp_path)

    def test_max_items_only(self, generator):
        """Test that array field with only maxItems generates sql_expression rule."""
        contract_dict = self.create_basic_contract(
            properties=[
                {
                    "name": "items",
                    "physicalType": "ARRAY<STRING>",
                    "logicalType": "array",
                    "logicalTypeOptions": {
                        "maxItems": 10,
                    },
                }
            ]
        )

        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            rules = generator.generate_rules_from_contract(
                contract_file=temp_path, generate_predefined_rules=True, process_text_rules=False
            )

            # Verify the array size rule
            size_rule = next(r for r in rules if "too_many_items" in r["name"])
            assert size_rule["check"]["function"] == "sql_expression"
            assert size_rule["criticality"] == "error"
            assert size_rule["user_metadata"]["dimension"] == "validity"
            assert size_rule["check"]["arguments"]["expression"] == "items IS NULL OR size(items) <= 10"

        finally:
            os.unlink(temp_path)

    def test_min_and_max_items_together(self, generator):
        """Test that array field with both minItems and maxItems generates a combined sql_expression rule."""
        contract_dict = self.create_basic_contract(
            properties=[
                {
                    "name": "categories",
                    "physicalType": "ARRAY<STRING>",
                    "logicalType": "array",
                    "logicalTypeOptions": {
                        "minItems": 1,
                        "maxItems": 5,
                    },
                }
            ]
        )

        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            rules = generator.generate_rules_from_contract(
                contract_file=temp_path, generate_predefined_rules=True, process_text_rules=False
            )

            # Should generate one combined sql_expression rule for both min and max
            size_rule = next(r for r in rules if "invalid_size" in r["name"])
            assert size_rule["check"]["function"] == "sql_expression"
            assert size_rule["criticality"] == "error"
            assert size_rule["user_metadata"]["dimension"] == "validity"
            expression = size_rule["check"]["arguments"]["expression"]
            assert expression == "categories IS NULL OR (size(categories) >= 1 AND size(categories) <= 5)"

        finally:
            os.unlink(temp_path)

    def test_min_and_max_items_equal(self, generator):
        """Test that array field with equal minItems and maxItems generates an exact equality check."""
        contract_dict = self.create_basic_contract(
            properties=[
                {
                    "name": "coordinates",
                    "physicalType": "ARRAY<DOUBLE>",
                    "logicalType": "array",
                    "logicalTypeOptions": {
                        "minItems": 2,
                        "maxItems": 2,
                    },
                }
            ]
        )

        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            rules = generator.generate_rules_from_contract(
                contract_file=temp_path, generate_predefined_rules=True, process_text_rules=False
            )

            # Should generate exact equality rule
            size_rule = next(r for r in rules if "invalid_size" in r["name"])
            assert size_rule["check"]["function"] == "sql_expression"
            assert size_rule["criticality"] == "error"
            assert size_rule["user_metadata"]["dimension"] == "validity"
            assert size_rule["check"]["arguments"]["expression"] == "coordinates IS NULL OR size(coordinates) = 2"

        finally:
            os.unlink(temp_path)

    def test_array_without_items_bounds_generates_no_size_rule(self, generator):
        """Test that an array with options but neither minItems nor maxItems generates no size rule."""
        contract_dict = self.create_basic_contract(
            properties=[
                {
                    "name": "tags",
                    "physicalType": "ARRAY<STRING>",
                    "logicalType": "array",
                    "logicalTypeOptions": {"uniqueItems": True},
                }
            ]
        )

        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            rules = generator.generate_rules_from_contract(
                contract_file=temp_path, generate_schema_validation=False, process_text_rules=False
            )

            assert not rules
        finally:
            os.unlink(temp_path)

    @pytest.mark.parametrize(
        "options, reason",
        [
            ({"minItems": "2"}, "minItems must be an integer of 0 or more, got '2'"),
            ({"maxItems": True}, "maxItems must be an integer of 0 or more, got 'True'"),
            ({"minItems": -1}, "minItems must be an integer of 0 or more, got '-1'"),
            ({"maxItems": 2.5}, "maxItems must be an integer of 0 or more, got '2.5'"),
            ({"minItems": 3, "maxItems": 1}, "minItems 3 is greater than maxItems 1"),
        ],
    )
    def test_invalid_items_bounds_are_skipped_with_warning(self, generator, caplog, options, reason):
        """Test that minItems/maxItems that aren't integers of 0 or more, or are in reverse order, are skipped."""
        contract_dict = self.create_basic_contract(
            properties=[
                {
                    "name": "tags",
                    "physicalType": "ARRAY<STRING>",
                    "logicalType": "array",
                    "logicalTypeOptions": options,
                }
            ]
        )

        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            with caplog.at_level(logging.WARNING):
                rules = generator.generate_rules_from_contract(
                    contract_file=temp_path, generate_schema_validation=False, process_text_rules=False
                )

            assert not rules
            assert f"Skipping array size on 'tags': {reason}." in caplog.messages
        finally:
            os.unlink(temp_path)

    @pytest.mark.parametrize(
        "options, reason",
        [
            ({"minLength": "5"}, "minLength must be an integer of 0 or more, got '5'"),
            ({"maxLength": "10 OR 1=1"}, "maxLength must be an integer of 0 or more, got '10 OR 1=1'"),
            ({"maxLength": True}, "maxLength must be an integer of 0 or more, got 'True'"),
            ({"minLength": -1}, "minLength must be an integer of 0 or more, got '-1'"),
            ({"maxLength": 2.5}, "maxLength must be an integer of 0 or more, got '2.5'"),
            ({"minLength": 5.0}, "minLength must be an integer of 0 or more, got '5.0'"),
            ({"minLength": False}, "minLength must be an integer of 0 or more, got 'False'"),
            ({"maxLength": [5]}, "maxLength must be an integer of 0 or more, got '[5]'"),
            ({"maxLength": {"value": 5}}, "maxLength must be an integer of 0 or more, got '{'value': 5}'"),
            ({"minLength": 10, "maxLength": 5}, "minLength 10 is greater than maxLength 5"),
        ],
    )
    def test_invalid_length_bounds_are_skipped_with_warning(self, generator, caplog, options, reason):
        """Test that minLength/maxLength that aren't integers of 0 or more, or are in reverse order, are skipped."""
        contract_dict = self.create_basic_contract(
            properties=[
                {
                    "name": "code",
                    "physicalType": "STRING",
                    "logicalType": "string",
                    "logicalTypeOptions": options,
                }
            ]
        )

        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            with caplog.at_level(logging.WARNING):
                rules = generator.generate_rules_from_contract(
                    contract_file=temp_path, generate_schema_validation=False, process_text_rules=False
                )

            assert not rules
            assert f"Skipping string length on 'code': {reason}." in caplog.messages
        finally:
            os.unlink(temp_path)

    def test_field_with_logical_type_options_but_no_constraints(self, generator):
        """Test field with logicalTypeOptions but no min/max constraints."""
        contract_dict = self.create_basic_contract(
            properties=[
                {
                    "name": "status",
                    "physicalType": "STRING",
                    "logicalType": "string",
                    "logicalTypeOptions": {
                        "description": "User status field",
                        # No minimum, maximum, minLength, maxLength, etc.
                    },
                }
            ]
        )

        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            rules = generator.generate_rules_from_contract(
                contract_file=temp_path, generate_predefined_rules=True, process_text_rules=False
            )

            # Should not generate any range or length rules for this field
            # Only count rules for 'status' field
            status_rules = [r for r in rules if "status" in r.get("name", "")]
            # There should be no constraint-based rules
            constraint_rules = [
                r
                for r in status_rules
                if any(
                    func in r["check"]["function"]
                    for func in (
                        "is_in_range",
                        "is_length_between",
                        "is_aggr_not_less_than",
                        "is_aggr_not_greater_than",
                    )
                )
            ]
            assert len(constraint_rules) == 0

        finally:
            os.unlink(temp_path)


class TestDataContractGeneratorExclusiveBounds(DataContractGeneratorTestBase):
    """Test strict rules generated from exclusiveMinimum/exclusiveMaximum."""

    @staticmethod
    def _check(function: str, limit: object, column: str = "value") -> dict:
        return {"function": function, "arguments": {"column": column, "limit": limit}}

    @pytest.mark.parametrize(
        "logical_type, physical_type, options, expected",
        [
            # ODCS v3.0.x: a flag that makes minimum/maximum exclusive, replacing that side's inclusive check
            (
                "integer",
                "INT",
                {"minimum": 0, "exclusiveMinimum": True},
                [("at_or_below_exclusive_minimum", "is_greater_than", 0)],
            ),
            (
                "integer",
                "INT",
                {"maximum": 10, "exclusiveMaximum": True},
                [("at_or_above_exclusive_maximum", "is_less_than", 10)],
            ),
            (
                "integer",
                "INT",
                {"minimum": 18, "maximum": 100, "exclusiveMaximum": True},  # the ODCS v3.0.2 all-data-types example
                [("below_minimum", "is_not_less_than", 18), ("at_or_above_exclusive_maximum", "is_less_than", 100)],
            ),
            (
                "integer",
                "INT",
                {"maximum": 10, "exclusiveMaximum": False},
                [("above_maximum", "is_not_greater_than", 10)],
            ),
            # ODCS v3.1.0+: a bound of its own
            (
                "number",
                "DOUBLE",
                {"exclusiveMinimum": 0.5},
                [("at_or_below_exclusive_minimum", "is_greater_than", 0.5)],
            ),
            ("integer", "INT", {"exclusiveMaximum": 5.5}, [("at_or_above_exclusive_maximum", "is_less_than", 5.5)]),
            (
                "integer",
                "INT",
                {"minimum": 1, "exclusiveMaximum": 100},
                [("below_minimum", "is_not_less_than", 1), ("at_or_above_exclusive_maximum", "is_less_than", 100)],
            ),
            # Inclusive checks come first, whichever side they are on
            (
                "integer",
                "INT",
                {"exclusiveMinimum": 0, "maximum": 100},
                [
                    ("above_maximum", "is_not_greater_than", 100),
                    ("at_or_below_exclusive_minimum", "is_greater_than", 0),
                ],
            ),
            (
                "integer",
                "INT",
                {"exclusiveMinimum": 0, "exclusiveMaximum": 100},
                [
                    ("at_or_below_exclusive_minimum", "is_greater_than", 0),
                    ("at_or_above_exclusive_maximum", "is_less_than", 100),
                ],
            ),
            (
                "date",
                "DATE",
                {"exclusiveMaximum": "2030-01-01"},
                [("at_or_above_exclusive_maximum", "is_less_than", "2030-01-01")],
            ),
            (
                "timestamp",
                "TIMESTAMP",
                {"exclusiveMinimum": datetime.datetime(2024, 1, 1, 10)},
                [
                    (
                        "at_or_below_exclusive_minimum",
                        "is_greater_than",
                        "2024-01-01T10:00:00+00:00",
                    )
                ],
            ),
            (
                "timestamp",
                "TIMESTAMP",
                {"exclusiveMinimum": "2024-01-01T10:00:00+00:00"},
                [("at_or_below_exclusive_minimum", "is_greater_than", "2024-01-01T10:00:00+00:00")],
            ),
            (
                "timestamp",
                "TIMESTAMP_NTZ",
                {"exclusiveMaximum": "2024-01-01T18:00:00+02:00"},
                [("at_or_above_exclusive_maximum", "is_less_than", "TIMESTAMP_NTZ '2024-01-01 16:00:00'")],
            ),
        ],
    )
    def test_exclusive_bounds_generate_strict_checks(
        self, generator, caplog, logical_type, physical_type, options, expected
    ):
        """Test that exclusive bounds in either ODCS form add a strict is_greater_than / is_less_than rule."""
        prop = {
            "name": "value",
            "physicalType": physical_type,
            "logicalType": logical_type,
            "logicalTypeOptions": options,
        }

        with caplog.at_level(logging.WARNING):
            rules = self._generate_range_rules(generator, prop)

        assert [(r["name"], r["check"]) for r in rules] == [
            (f"value_{name_suffix}", self._check(function, limit)) for name_suffix, function, limit in expected
        ]
        assert not [r for r in caplog.records if r.name == contract_rules_generator_module.__name__]

    def test_exclusive_bound_on_text_column_compares_try_cast(self, generator):
        """Test that a strict rule on a column stored as text compares it through try_cast, like the inclusive ones."""
        rules = self._generate_range_rules(
            generator,
            {
                "name": "value",
                "physicalType": "STRING",
                "logicalType": "timestamp",
                "logicalTypeOptions": {"exclusiveMinimum": "2024-01-01T00:00:00"},
            },
        )

        assert [r["check"] for r in rules] == [
            self._check("is_greater_than", "2024-01-01T00:00:00+00:00", column=per_value_timestamp("value"))
        ]

    def test_exclusive_bound_rule_carries_contract_metadata(self, generator):
        """Test that a strict rule carries the same metadata as the other range rules."""
        rules = self._generate_range_rules(
            generator,
            {
                "name": "qty",
                "physicalType": "INT",
                "logicalType": "integer",
                "logicalTypeOptions": {"exclusiveMinimum": 0},
            },
        )

        assert rules == [
            {
                "check": self._check("is_greater_than", 0, column="qty"),
                "name": "qty_at_or_below_exclusive_minimum",
                "criticality": "error",
                "user_metadata": {
                    "contract_id": "test",
                    "contract_version": "1.0.0",
                    "odcs_version": "v3.0.2",
                    "schema": "test_table",
                    "field": "qty",
                    "dimension": "validity",
                    "rule_type": "predefined",
                },
            }
        ]

    def test_all_range_bounds_on_one_column_do_not_conflict(self, generator):
        """Test that inclusive and exclusive bounds on one column pass the semantic validator in fail mode."""
        rules = self._generate_range_rules(
            generator,
            {
                "name": "value",
                "physicalType": "INT",
                "logicalType": "integer",
                "logicalTypeOptions": {"minimum": 1, "maximum": 99, "exclusiveMinimum": 0, "exclusiveMaximum": 100},
            },
        )

        assert [r["name"] for r in rules] == [
            "value_out_of_range",
            "value_at_or_below_exclusive_minimum",
            "value_at_or_above_exclusive_maximum",
        ]
        assert not DQEngine.validate_checks(rules, semantic_validation_mode=ChecksSemanticValidationMode.FAIL).errors

    @pytest.mark.parametrize("api_version", ["v3.0.2", "v3.1.0", "v3.2.0"])
    def test_exclusive_bounds_are_read_in_every_odcs_version(self, generator, api_version):
        """Test that both exclusive forms are read by the value's type, whatever the contract's apiVersion."""
        rules = self._generate_range_rules(
            generator,
            {
                "name": "value",
                "physicalType": "INT",
                "logicalType": "integer",
                "logicalTypeOptions": {"minimum": 0, "exclusiveMinimum": True, "exclusiveMaximum": 100},
            },
            api_version=api_version,
        )

        assert [(r["name"], r["check"]) for r in rules] == [
            ("value_at_or_below_exclusive_minimum", self._check("is_greater_than", 0)),
            ("value_at_or_above_exclusive_maximum", self._check("is_less_than", 100)),
        ]

    def test_flag_with_invalid_bound_warns_once(self, generator, caplog):
        """Test that exclusiveMinimum: true reuses the validated minimum, so an invalid one is reported once."""
        with caplog.at_level(logging.WARNING):
            rules = self._generate_range_rules(
                generator,
                {
                    "name": "value",
                    "physicalType": "INT",
                    "logicalType": "integer",
                    "logicalTypeOptions": {"minimum": "other_column", "exclusiveMinimum": True},
                },
            )

        assert not rules
        assert [r.getMessage() for r in caplog.records if r.name == contract_rules_generator_module.__name__] == [
            "Skipping minimum on 'value': 'other_column' is not a number."
        ]


class TestDataContractGeneratorLLM(DataContractGeneratorTestBase):
    """Test LLM-based text rule generation with mocked LLM output."""

    def _load_contract_and_get_model(self, temp_path):
        """Helper to load contract and extract first schema (ODCS v3.x)."""
        odcs = resolve_data_contract(data_contract_location=temp_path)
        schema = odcs.schema_[0]  # Get first schema
        return schema

    def _create_test_rules_generator(self, mock_workspace_client):
        """Helper to create a test rules generator with mocked workspace client."""
        return DataContractRulesGenerator(workspace_client=mock_workspace_client)

    def _verify_schema_info(self, schema_info, expected_columns):
        """Helper to verify schema info structure."""
        schema_dict = json.loads(schema_info)
        assert "columns" in schema_dict
        assert len(schema_dict["columns"]) == len(expected_columns)
        column_names = [col["name"] for col in schema_dict["columns"]]
        for col_name in expected_columns:
            assert col_name in column_names

    def test_build_schema_info_from_model(self, generator, mock_workspace_client):
        """Test that schema info is correctly built from a model."""
        contract_dict = self.create_basic_contract(
            properties=[
                {"name": "customer_id", "physicalType": "STRING", "logicalType": "string"},
                {"name": "order_date", "physicalType": "DATE", "logicalType": "date"},
                {"name": "amount", "physicalType": "DOUBLE", "logicalType": "number"},
            ]
        )
        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            model = self._load_contract_and_get_model(temp_path)
            gen = self._create_test_rules_generator(mock_workspace_client)
            build_schema_info = getattr(gen, "_build_schema_info_from_model")
            schema_info = build_schema_info(model)
            self._verify_schema_info(schema_info, ["customer_id", "order_date", "amount"])
        finally:
            os.unlink(temp_path)

    def _create_text_rule_llm_mock(self):
        """Helper to create LLM mock for text rule tests."""
        mock_prediction = Mock()
        mock_prediction.quality_rules = json.dumps(
            [
                {
                    "criticality": "error",
                    "check": {
                        "function": "regex_match",
                        "arguments": {
                            "column": "email",
                            "regex": "^[a-zA-Z0-9._%+-]+@(company\\.com|partner\\.com)$",
                        },
                    },
                }
            ]
        )
        mock_llm_engine = Mock()
        mock_llm_engine.detect_business_rules_with_llm.return_value = mock_prediction
        return mock_llm_engine

    def _verify_text_rules(self, rules, mock_llm_engine):
        """Helper to verify text rule generation."""
        assert mock_llm_engine.detect_business_rules_with_llm.called
        assert len(rules) > 0
        text_rules = [r for r in rules if r.get("user_metadata", {}).get("rule_type") == "text_llm"]
        assert len(text_rules) > 0
        assert text_rules[0]["check"]["function"] == "regex_match"
        assert text_rules[0]["criticality"] == "error"
        assert text_rules[0]["user_metadata"]["field"] == "email"
        assert text_rules[0]["user_metadata"]["rule_type"] == "text_llm"
        assert "text_expectation" in text_rules[0]["user_metadata"]

    def test_text_rules_with_mocked_llm_output(self, generator):
        """Test text rule processing with mocked LLM output (based on REAL LLM structure)."""
        contract_dict = self.create_contract_with_quality(
            property_name="email",
            logical_type="string",
            quality_checks=[
                {
                    "type": "text",
                    "description": "Email addresses must be valid and from approved domains (company.com or partner.com)",
                }
            ],
        )
        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            mock_llm_engine = self._create_text_rule_llm_mock()
            generator.llm_engine = mock_llm_engine
            rules = generator.generate_rules_from_contract(
                contract_file=temp_path, generate_predefined_rules=False, process_text_rules=True
            )
            self._verify_text_rules(rules, mock_llm_engine)
        finally:
            os.unlink(temp_path)

    def test_text_rules_skipped_when_llm_disabled(self, generator):
        """Test that text rules are skipped when LLM is not available."""
        contract_dict = self.create_contract_with_quality(
            property_name="user_id",
            logical_type="string",
            quality_checks=[
                {
                    "type": "text",
                    "description": "User IDs must follow the corporate standard format",
                }
            ],
        )

        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            # Generator without LLM engine (llm_engine=None by default in fixture)
            rules = generator.generate_rules_from_contract(
                contract_file=temp_path,
                generate_predefined_rules=False,
                process_text_rules=True,
            )

            # Should generate no text_llm rules (only schema_validation when schema is present)
            text_rules = [r for r in rules if r.get("user_metadata", {}).get("rule_type") == "text_llm"]
            assert len(text_rules) == 0, "Should skip text rules when LLM is not available"

        finally:
            os.unlink(temp_path)

    def test_text_rules_skipped_when_process_text_false(self, generator):
        """Test that text rules are skipped when process_text_rules=False."""
        contract_dict = self.create_contract_with_quality(
            property_name="user_id",
            logical_type="string",
            quality_checks=[
                {
                    "type": "text",
                    "description": "User IDs must follow the corporate standard format",
                }
            ],
        )

        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            # Mock LLM engine
            mock_llm_engine = Mock()
            generator.llm_engine = mock_llm_engine

            # Generate with process_text_rules=False
            rules = generator.generate_rules_from_contract(
                contract_file=temp_path,
                generate_predefined_rules=False,
                process_text_rules=False,
            )

            # Should not call LLM
            assert not mock_llm_engine.detect_business_rules_with_llm.called

            # Should generate no text_llm rules (only schema_validation)
            text_rules = [r for r in rules if r.get("user_metadata", {}).get("rule_type") == "text_llm"]
            assert len(text_rules) == 0, "Should skip text rules when process_text_rules=False"

        finally:
            os.unlink(temp_path)

    def _create_multiple_text_rules_llm_mock(self):
        """Helper to create LLM mock with side_effect for multiple text rules."""
        mock_prediction1 = Mock()
        mock_prediction1.quality_rules = json.dumps(
            [
                {
                    "criticality": "error",
                    "check": {
                        "function": "is_unique",
                        "arguments": {"columns": ["order_id"]},
                    },
                }
            ]
        )
        mock_prediction2 = Mock()
        mock_prediction2.quality_rules = json.dumps(
            [
                {
                    "criticality": "error",
                    "check": {
                        "function": "regex_match",
                        "arguments": {"column": "customer_email", "regex": "^[a-zA-Z0-9._%+-]+@.+$"},
                    },
                }
            ]
        )
        mock_llm_engine = Mock()
        mock_llm_engine.detect_business_rules_with_llm.side_effect = [mock_prediction1, mock_prediction2]
        return mock_llm_engine

    def _verify_multiple_text_rules(self, rules, mock_llm_engine):
        """Helper to verify multiple text rules were generated."""
        assert mock_llm_engine.detect_business_rules_with_llm.call_count == 2
        text_rules = [r for r in rules if r.get("user_metadata", {}).get("rule_type") == "text_llm"]
        assert len(text_rules) == 2
        fields_with_rules = {r["user_metadata"]["field"] for r in text_rules}
        assert "order_id" in fields_with_rules
        assert "customer_email" in fields_with_rules

        assert len(text_rules) > 0

        for rule in text_rules:
            # Use DQEngine's validate_checks method
            validation_status = DQEngine.validate_checks([rule], validate_custom_check_functions=False)
            assert not validation_status.has_errors, f"Rule validation failed: {validation_status.errors}"

            # Additionally check user_metadata if present (this is contract-specific, not in DQEngine validation)
            if "user_metadata" in rule:
                assert isinstance(rule["user_metadata"], dict), "user_metadata must be a dictionary"

        # Verify all are text_llm rules
        for rule in text_rules:
            assert rule["user_metadata"]["rule_type"] == "text_llm"

    def test_multiple_text_rules_processed(self, generator):
        """Test that multiple text rules are all processed by LLM (based on REAL LLM structure)."""
        contract_dict = {
            "kind": "DataContract",
            "apiVersion": "v3.0.2",
            "id": "multi-text-rules",
            "name": "multi-text-rules",
            "version": "1.0.0",
            "status": "active",
            "schema": [
                {
                    "name": "orders",
                    "physicalType": "table",
                    "properties": [
                        {
                            "name": "order_id",
                            "physicalType": "STRING",
                            "logicalType": "string",
                            "quality": [{"type": "text", "description": "Order IDs must be unique across all systems"}],
                        },
                        {
                            "name": "customer_email",
                            "physicalType": "STRING",
                            "logicalType": "string",
                            "quality": [{"type": "text", "description": "Email must be valid and deliverable"}],
                        },
                    ],
                }
            ],
        }
        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            mock_llm_engine = self._create_multiple_text_rules_llm_mock()
            generator.llm_engine = mock_llm_engine
            rules = generator.generate_rules_from_contract(
                contract_file=temp_path,
                generate_predefined_rules=False,
                process_text_rules=True,
            )
            self._verify_multiple_text_rules(rules, mock_llm_engine)
        finally:
            os.unlink(temp_path)

    # Additional tests for coverage improvement

    @pytest.mark.parametrize(
        "timestamp_format",
        [
            "yyyy-MM-dd HH:mm:ss",
            "yyyy-MM-dd'T'HH:mm:ss.SSSXXX",
            "dd/MM/yy hh:mm a",
            "dd 'de' MMMM yyyy HH:mm",
            "hh 'o''clock' a",
        ],
    )
    @pytest.mark.parametrize("logical_type", ["timestamp", "datetime"])
    def test_format_generates_timestamp_validation(self, generator, caplog, timestamp_format, logical_type):
        """Test that format on a timestamp (or datetime) field generates is_valid_timestamp with the format unchanged."""
        contract_dict = self.create_basic_contract(
            properties=[
                {
                    "name": "created_at",
                    "physicalType": "TIMESTAMP",
                    "logicalType": logical_type,
                    "required": True,
                    "logicalTypeOptions": {"format": timestamp_format},
                }
            ]
        )

        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            with caplog.at_level(logging.WARNING):
                rules = generator.generate_rules_from_contract(
                    contract_file=temp_path, generate_predefined_rules=True, process_text_rules=False
                )

            # Should generate is_valid_timestamp rule with the JDK DateTimeFormatter pattern Spark expects
            timestamp_rules = [r for r in rules if "is_valid_timestamp" in r["check"]["function"]]
            assert len(timestamp_rules) == 1
            assert timestamp_rules[0]["check"]["arguments"]["timestamp_format"] == timestamp_format
            assert not [r for r in caplog.records if r.name == contract_rules_generator_module.__name__]
        finally:
            os.unlink(temp_path)

    def test_format_generates_time_validation(self, generator):
        """Test that format on a time field generates an is_valid_timestamp rule."""
        contract_dict = self.create_basic_contract(
            properties=[
                {
                    "name": "start_time",
                    "physicalType": "STRING",
                    "logicalType": "time",
                    "logicalTypeOptions": {"format": "HH:mm:ss"},
                }
            ]
        )
        contract_dict["apiVersion"] = "v3.1.0"
        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            rules = generator.generate_rules_from_contract(
                contract_file=temp_path, generate_schema_validation=False, process_text_rules=False
            )

            assert len(rules) == 1
            assert rules[0]["check"] == {
                "function": "is_valid_timestamp",
                "arguments": {"column": "start_time", "timestamp_format": "HH:mm:ss"},
            }
        finally:
            os.unlink(temp_path)

    def test_time_bounds_are_skipped_with_warning(self, generator, caplog):
        """Test that time bounds are skipped with a warning while the time format rule is still generated."""
        contract_dict = self.create_basic_contract(
            properties=[
                {
                    "name": "start_time",
                    "physicalType": "STRING",
                    "logicalType": "time",
                    "logicalTypeOptions": {"format": "HH:mm:ss", "minimum": "08:00:00", "maximum": "18:00:00"},
                }
            ]
        )
        contract_dict["apiVersion"] = "v3.1.0"
        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            with caplog.at_level(logging.WARNING):
                rules = generator.generate_rules_from_contract(
                    contract_file=temp_path, generate_schema_validation=False, process_text_rules=False
                )

            assert len(rules) == 1
            assert rules[0]["name"] == "start_time_valid_time_format"
            assert rules[0]["check"] == {
                "function": "is_valid_timestamp",
                "arguments": {"column": "start_time", "timestamp_format": "HH:mm:ss"},
            }
            assert (
                "Skipping range bounds on 'start_time': range bounds on time fields aren't supported yet."
                in caplog.messages
            )
        finally:
            os.unlink(temp_path)

    @pytest.mark.parametrize(
        "logical_type, physical_type, format_str",
        [("date", "DATE", "%Y-%m-%d"), ("date", "DATE", "%d/%m/%y"), ("timestamp", "TIMESTAMP", "%H:%M")],
    )
    def test_python_strftime_format_is_skipped_with_warning(
        self, generator, caplog, logical_type, physical_type, format_str
    ):
        """Test that a Python strftime format generates no rule and logs a warning."""
        contract_dict = self.create_basic_contract(
            properties=[
                {
                    "name": "event",
                    "physicalType": physical_type,
                    "logicalType": logical_type,
                    "required": True,
                    "logicalTypeOptions": {"format": format_str},
                }
            ]
        )

        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            with caplog.at_level(logging.WARNING):
                rules = generator.generate_rules_from_contract(
                    contract_file=temp_path, generate_predefined_rules=True, process_text_rules=False
                )

            assert not [r for r in rules if r["check"]["function"] in {"is_valid_date", "is_valid_timestamp"}]
            assert [r["check"]["function"] for r in rules if r["check"]["arguments"].get("column") == "event"] == [
                "is_not_null"
            ]
            assert (
                f"Skipping format on 'event': '{format_str}'; use a Spark datetime pattern such as 'yyyy-MM-dd'."
                in caplog.messages
            )
        finally:
            os.unlink(temp_path)

    def test_non_string_format_is_not_treated_as_strftime(self, generator, caplog):
        """Test that a non-string format is not treated as strftime."""
        contract_dict = self.create_basic_contract(
            properties=[
                {
                    "name": "event",
                    "physicalType": "DATE",
                    "logicalType": "date",
                    "logicalTypeOptions": {"format": ["%"]},
                }
            ]
        )

        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            with caplog.at_level(logging.WARNING, logger=contract_rules_generator_module.__name__):
                rules = generator.generate_rules_from_contract(
                    contract_file=temp_path, generate_predefined_rules=True, process_text_rules=False
                )

            assert not [r for r in rules if r["check"]["function"] in {"is_valid_date", "is_valid_timestamp"}]
            assert not [message for message in caplog.messages if "is a Python strftime pattern" in message]
        finally:
            os.unlink(temp_path)

    def test_contract_with_empty_schema_list(self, generator):
        """Test handling of contract with empty schema list."""
        contract_dict = {
            "kind": "DataContract",
            "apiVersion": "v3.0.2",
            "id": "test:empty_schema",
            "name": "Empty Schema Contract",
            "version": "1.0.0",
            "status": "active",
            "schema": [],  # Empty list
        }

        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            rules = generator.generate_rules_from_contract(
                contract_file=temp_path, generate_predefined_rules=True, process_text_rules=False
            )

            # Should return empty list
            assert len(rules) == 0
        finally:
            os.unlink(temp_path)

    def test_schema_without_name_uses_unknown(self, generator):
        """Test that schema without name uses 'unknown_schema' in metadata."""
        contract_dict = {
            "kind": "DataContract",
            "apiVersion": "v3.0.2",
            "id": "test:no_name",
            "name": "No Name Schema Contract",
            "version": "1.0.0",
            "status": "active",
            "schema": [
                {
                    # No 'name' field
                    "physicalType": "table",
                    "properties": [
                        {"name": "field1", "physicalType": "STRING", "logicalType": "string", "required": True}
                    ],
                }
            ],
        }

        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            rules = generator.generate_rules_from_contract(
                contract_file=temp_path, generate_predefined_rules=True, process_text_rules=False
            )

            assert len(rules) >= 1
            # Metadata should use "unknown_schema"
            assert rules[0]["user_metadata"]["schema"] == "unknown_schema"
        finally:
            os.unlink(temp_path)

    def test_property_without_name_is_skipped(self, generator, caplog):
        """Test that property without name is skipped and warning is logged."""
        contract_dict = {
            "kind": "DataContract",
            "apiVersion": "v3.0.2",
            "id": "test:no_prop_name",
            "name": "Property Without Name Contract",
            "version": "1.0.0",
            "status": "active",
            "schema": [
                {
                    "name": "test_schema",
                    "properties": [
                        {"name": "valid_field", "physicalType": "STRING", "logicalType": "string", "required": True},
                        # Property without name - should be skipped
                        {"logicalType": "integer", "required": False},
                    ],
                }
            ],
        }

        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            with caplog.at_level(logging.WARNING):
                rules = generator.generate_rules_from_contract(
                    contract_file=temp_path,
                    generate_predefined_rules=True,
                    process_text_rules=False,
                )

            # Should have rules for valid_field only (schema_validation has no 'field')
            field_names = {rule["user_metadata"]["field"] for rule in rules if "field" in rule["user_metadata"]}
            assert "valid_field" in field_names
            # Should NOT have rules for the unnamed property
            assert all("None" not in name for name in field_names)

            # Should log warning about skipping property without name
            assert "has a field with no 'name'" in caplog.text
        finally:
            os.unlink(temp_path)

    @staticmethod
    def _assert_invalid_explicit_rules_filtered(rules, caplog):
        """Assert that invalid explicit rules were filtered and expected warnings were logged."""
        explicit = [r for r in rules if r.get("user_metadata", {}).get("rule_type") == "explicit"]
        assert len(explicit) == 0, "Invalid explicit rules should be filtered out"
        assert len(get_schema_validation_rules(rules)) == 1
        assert "Excluding invalid rule" in caplog.text
        assert "invalid_rule" in caplog.text
        assert "excluded 2 invalid rule(s)" in caplog.text

    def test_invalid_explicit_rule_is_filtered_out(self, generator, caplog):
        """Test that contracts with invalid explicit rules filter them out with warnings."""
        contract_dict = {
            "kind": "DataContract",
            "apiVersion": "v3.0.2",
            "id": "test:invalid_rule",
            "name": "Invalid Rule Contract",
            "version": "1.0.0",
            "status": "active",
            "schema": [
                {
                    "name": "test_schema",
                    "properties": [
                        {
                            "name": "amount",
                            "physicalType": "DOUBLE",
                            "logicalType": "number",
                            "quality": [
                                {
                                    "type": "custom",
                                    "engine": "dqx",
                                    "implementation": {
                                        "check": {
                                            "function": "nonexistent_function_that_does_not_exist",
                                            "arguments": {"column": "amount", "limit": 1000},
                                        },
                                        "name": "invalid_rule",
                                        "criticality": "error",
                                    },
                                },
                                {
                                    "type": "custom",
                                    "engine": "dqx",
                                    "implementation": {
                                        "check": "invalid_format",
                                        "name": "invalid_rule",
                                        "criticality": "error",
                                    },
                                },
                            ],
                        }
                    ],
                }
            ],
        }

        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            with caplog.at_level(logging.WARNING):
                rules = generator.generate_rules_from_contract(
                    contract_file=temp_path,
                    generate_predefined_rules=False,
                    process_text_rules=False,
                )
            self._assert_invalid_explicit_rules_filtered(rules, caplog)
        finally:
            os.unlink(temp_path)

    def test_deep_nested_fields_hit_recursion_limit(self, generator, caplog):
        """Test that deeply nested fields hit recursion limit and log warning."""

        # Create a deeply nested structure (25 levels deep, limit is 20)
        def create_nested_property(depth):
            if depth == 0:
                return {"name": "leaf", "physicalType": "STRING", "logicalType": "string", "required": True}
            return {
                "name": f"level_{depth}",
                "physicalType": "BINARY",
                "logicalType": "object",
                "properties": [create_nested_property(depth - 1)],
            }

        contract_dict = self.create_basic_contract(properties=[create_nested_property(25)])

        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            generator.generate_rules_from_contract(
                contract_file=temp_path, generate_predefined_rules=True, process_text_rules=False
            )

            # Should log warning about max recursion depth
            assert "Maximum recursion depth" in caplog.text or "exceeded" in caplog.text
        finally:
            os.unlink(temp_path)

    def test_file_not_found_raises_error(self, generator):
        """Test that non-existent contract file raises FileNotFoundError."""
        with pytest.raises(NotFound, match="Contract file not found"):
            generator.generate_rules_from_contract(contract_file="/nonexistent/path/contract.yaml")

    def test_invalid_yaml_raises_value_error(self, generator):
        """Test that invalid contract structure raises ValueError."""
        # Create temp file with malformed ODCS contract (missing required fields)
        with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
            f.write("kind: DataContract\n")
            f.write("apiVersion: v3.0.2\n")
            f.write("invalid_structure: not_a_valid_contract\n")
            # Missing required fields like 'id', 'name', 'version', 'status'
            temp_path = f.name

        try:
            with pytest.raises(ODCSContractError, match="Failed to parse ODCS contract"):
                generator.generate_rules_from_contract(contract_file=temp_path)
        finally:
            os.unlink(temp_path)

    def test_schema_level_text_rules(self, generator, mock_workspace_client, mock_spark):
        """Test text rules defined at schema level (not property level)."""
        mock_llm = Mock()
        mock_llm.detect_business_rules_with_llm = Mock(
            return_value=Mock(
                quality_rules=[
                    {
                        "check": {"function": "is_unique", "arguments": {"columns": ["id", "timestamp"]}},
                        "name": "unique_records",
                        "criticality": "error",
                    }
                ]
            )
        )

        gen_with_llm = DataContractRulesGenerator(workspace_client=mock_workspace_client, llm_engine=mock_llm)

        # Contract with schema-level text rule (not property-level)
        contract_dict = {
            "kind": "DataContract",
            "apiVersion": "v3.0.2",
            "id": "test:schema_text",
            "name": "Schema Level Text Rules",
            "version": "1.0.0",
            "status": "active",
            "schema": [
                {
                    "name": "test_schema",
                    "physicalType": "table",
                    "quality": [  # Schema-level quality
                        {"type": "text", "description": "Records should be unique by id and timestamp"}
                    ],
                    "properties": [
                        {"name": "id", "physicalType": "STRING", "logicalType": "string"},
                        {"name": "timestamp", "physicalType": "TIMESTAMP", "logicalType": "timestamp"},
                    ],
                }
            ],
        }

        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            rules = gen_with_llm.generate_rules_from_contract(
                contract_file=temp_path, generate_predefined_rules=False, process_text_rules=True
            )

            # Should have called LLM for schema-level text rule
            assert mock_llm.detect_business_rules_with_llm.called
            assert len(rules) >= 1
        finally:
            os.unlink(temp_path)

    def test_explicit_rule_with_object_implementation(self, generator):
        """Test explicit rule where implementation is an object with attributes (not dict)."""
        # Load a contract that will have implementation as Pydantic objects
        contract_dict = self.create_contract_with_quality(
            property_name="test_field",
            logical_type="string",
            quality_checks=[
                {
                    "type": "custom",
                    "engine": "dqx",
                    "implementation": {
                        "name": "test_rule",
                        "criticality": "warn",
                        "check": {"function": "is_not_null", "arguments": {"column": "test_field"}},
                    },
                }
            ],
        )

        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            # Load using datacontract-cli which returns Pydantic models
            data_contract = DataContract(data_contract_file=temp_path)

            rules = generator.generate_rules_from_contract(
                contract=data_contract,
                generate_predefined_rules=False,
                process_text_rules=False,
            )

            explicit = [r for r in rules if r.get("user_metadata", {}).get("rule_type") == "explicit"]
            assert len(explicit) >= 1
            assert explicit[0]["criticality"] == "warn"
        finally:
            os.unlink(temp_path)

    def test_schema_with_no_properties(self, generator):
        """Test schema with empty or missing properties list."""
        contract_dict = {
            "kind": "DataContract",
            "apiVersion": "v3.0.2",
            "id": "test:no_props",
            "name": "No Properties",
            "version": "1.0.0",
            "status": "active",
            "schema": [
                {
                    "name": "empty_schema",
                    "physicalType": "table",
                    # No 'properties' field
                }
            ],
        }

        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            rules = generator.generate_rules_from_contract(
                contract_file=temp_path, generate_predefined_rules=True, process_text_rules=False
            )

            # Should return empty list
            assert len(rules) == 0
        finally:
            os.unlink(temp_path)


class TestDataContractGeneratorSkippedQuality(DataContractGeneratorTestBase):
    """Test that quality entries which do not become rules are logged."""

    _QTY = "property 'qty' in schema 'test_table'"
    _SODA = {"type": "custom", "engine": "soda", "description": "soda check"}

    def _qty_contract(self, quality_checks):
        return self.create_contract_with_quality(
            property_name="qty", logical_type="integer", quality_checks=quality_checks
        )

    def _generate(self, generator, caplog, contract_dict, **kwargs):
        temp_path = self.create_test_contract_file(custom_contract=contract_dict)
        try:
            with caplog.at_level(logging.INFO):
                rules = generator.generate_rules_from_contract(
                    contract_file=temp_path, generate_predefined_rules=False, generate_schema_validation=False, **kwargs
                )
        finally:
            os.unlink(temp_path)
        return rules

    def _generate_with_warnings(self, generator, caplog, contract_dict, **kwargs):
        rules = self._generate(generator, caplog, contract_dict, **kwargs)
        return rules, [rec.message for rec in caplog.records if rec.levelno == logging.WARNING]

    @staticmethod
    def _info_messages(caplog):
        return [
            rec.message for rec in caplog.records if rec.levelno == logging.INFO and "is False; skipped" in rec.message
        ]

    @pytest.mark.parametrize(
        "quality, expected",
        [
            (
                {"type": "sql", "description": "no negatives", "query": "SELECT COUNT(*) FROM {object}", "mustBe": 0},
                f"Skipping type 'sql' quality entry on {_QTY} (description: 'no negatives'): "
                "type: sql rules are not supported yet.",
            ),
            (
                {"type": "custom", "engine": "soda", "description": "soda check"},
                f"Skipping type 'custom' quality entry on {_QTY} (description: 'soda check'): "
                "engine 'soda' is not supported; only engine: dqx is supported.",
            ),
            (
                {"type": "custom", "description": "no engine"},
                f"Skipping type 'custom' quality entry on {_QTY} (description: 'no engine'): "
                "type: custom needs engine: dqx.",
            ),
            (
                {"type": "custom", "engine": "dqx", "description": "no check"},
                f"Skipping type 'custom' quality entry on {_QTY} (description: 'no check'): "
                "engine: dqx rules need an implementation with a 'check'.",
            ),
            (
                {"type": "great_expectations", "description": "unknown type"},
                f"Skipping type 'great_expectations' quality entry on {_QTY} (description: 'unknown type'): "
                "this quality type is not supported; use library, custom (engine: dqx) or text.",
            ),
            (
                {"description": "no type or metric"},
                f"Skipping quality entry with no type on {_QTY} (description: 'no type or metric'): "
                "quality entries need a type (library, custom or text) or a metric.",
            ),
        ],
        ids=[
            "sql",
            "custom_other_engine",
            "custom_no_engine",
            "custom_dqx_without_check",
            "unknown_type",
            "no_type_no_metric",
        ],
    )
    def test_quality_entry_is_skipped_with_warning(self, generator, caplog, quality, expected):
        rules, warnings = self._generate_with_warnings(generator, caplog, self._qty_contract([quality]))

        assert rules == []
        assert warnings == [expected]

    def test_text_quality_entry_is_skipped_with_warning_without_llm_extras(
        self, mock_workspace_client, mock_spark, caplog, monkeypatch
    ):
        monkeypatch.setattr(generator_module, "LLM_ENABLED", False)
        generator = DQGenerator(workspace_client=mock_workspace_client, spark=mock_spark)

        rules, warnings = self._generate_with_warnings(
            generator, caplog, self._qty_contract([{"type": "text", "description": "Quantity should be positive"}])
        )

        assert rules == []
        assert warnings == [
            f"Skipping type 'text' quality entry on {self._QTY} (description: 'Quantity should be positive'): "
            "text rules need an LLM engine; install the LLM extras with pip install 'databricks-labs-dqx[llm]'."
        ]

    def test_text_quality_entry_without_description_is_skipped_with_warning(self, generator, caplog):
        generator.llm_engine = Mock()

        rules, warnings = self._generate_with_warnings(generator, caplog, self._qty_contract([{"type": "text"}]))

        assert rules == []
        assert warnings == [
            f"Skipping type 'text' quality entry on {self._QTY} (description: ''): text rules need a description."
        ]

    def test_library_opt_out_logs_one_info_line_and_no_warning(self, generator, caplog):
        contract_dict = self._qty_contract(
            [{"type": "library", "metric": "nullValues", "mustBe": 0}, {"metric": "nullValues", "mustBe": 0}]
        )

        rules, warnings = self._generate_with_warnings(generator, caplog, contract_dict, process_library_rules=False)

        assert rules == []
        assert warnings == []
        assert self._info_messages(caplog) == ["process_library_rules is False; skipped library quality entries: 2."]

    def test_text_opt_out_logs_one_info_line_and_no_warning(self, generator, caplog):
        quality = [{"type": "text", "description": "positive"}, {"type": "text"}]

        rules, warnings = self._generate_with_warnings(
            generator, caplog, self._qty_contract(quality), process_text_rules=False
        )

        assert rules == []
        assert warnings == []
        assert self._info_messages(caplog) == ["process_text_rules is False; skipped text quality entries: 2."]

    def test_both_opt_outs_log_one_info_line_each(self, generator, caplog):
        contract_dict = self._qty_contract(
            [
                {"type": "text", "description": "positive"},
                {"type": "library", "metric": "nullValues", "mustBe": 0},
                {"type": "sql", "description": "no negatives", "query": "SELECT COUNT(*) FROM {object}", "mustBe": 0},
            ]
        )
        contract_dict["schema"][0]["quality"] = [{"type": "text", "description": "has rows"}]

        _, warnings = self._generate_with_warnings(
            generator, caplog, contract_dict, process_text_rules=False, process_library_rules=False
        )

        assert warnings == [
            f"Skipping type 'sql' quality entry on {self._QTY} (description: 'no negatives'): "
            "type: sql rules are not supported yet."
        ]
        assert sorted(self._info_messages(caplog)) == [
            "process_library_rules is False; skipped library quality entries: 1.",
            "process_text_rules is False; skipped text quality entries: 2.",
        ]

    def test_malformed_library_entry_is_warned_once(self, generator, caplog):
        rules, warnings = self._generate_with_warnings(generator, caplog, self._qty_contract([{"type": "library"}]))

        assert rules == []
        assert len(warnings) == 1
        assert "Missing 'metric' on type: library quality entry" in warnings[0]

    @pytest.mark.parametrize(
        "quality",
        [
            {"type": "library", "metric": "nullValues", "mustBe": 0},
            {
                "type": "custom",
                "engine": "dqx",
                "implementation": {"check": {"function": "is_not_null", "arguments": {"column": "qty"}}},
            },
        ],
        ids=["library", "custom_dqx_with_check"],
    )
    def test_quality_entry_that_becomes_a_rule_is_not_warned(self, generator, caplog, quality):
        rules, warnings = self._generate_with_warnings(generator, caplog, self._qty_contract([quality]))

        assert len(rules) == 1
        assert warnings == []

    def test_text_quality_entry_with_llm_engine_and_description_is_not_warned(self, generator, caplog):
        prediction = Mock()
        prediction.quality_rules = json.dumps([{"check": {"function": "is_not_null", "arguments": {"column": "qty"}}}])
        generator.llm_engine = Mock()
        generator.llm_engine.detect_business_rules_with_llm.return_value = prediction

        rules, warnings = self._generate_with_warnings(
            generator, caplog, self._qty_contract([{"type": "text", "description": "Quantity should be positive"}])
        )

        assert len(rules) == 1
        assert warnings == []

    def test_schema_level_quality_entry_warning_omits_property(self, generator, caplog):
        contract_dict = self.create_basic_contract(
            schema_name="orders", properties=[{"name": "order_id", "physicalType": "STRING"}]
        )
        contract_dict["schema"][0]["quality"] = [self._SODA]

        rules, warnings = self._generate_with_warnings(generator, caplog, contract_dict)

        assert rules == []
        assert warnings == [
            "Skipping type 'custom' quality entry on schema 'orders' (description: 'soda check'): "
            "engine 'soda' is not supported; only engine: dqx is supported."
        ]

    def test_unnamed_property_quality_entry_warning_names_unnamed_property(self, generator, caplog):
        contract_dict = self.create_basic_contract(
            schema_name="orders", properties=[{"physicalType": "STRING", "quality": [self._SODA]}]
        )

        _, warnings = self._generate_with_warnings(generator, caplog, contract_dict)

        assert warnings == [
            "Skipping type 'custom' quality entry on an unnamed property in schema 'orders' "
            "(description: 'soda check'): engine 'soda' is not supported; only engine: dqx is supported."
        ]

    @pytest.mark.parametrize(
        "quality",
        [
            {
                "type": "custom",
                "engine": "dqx",
                "implementation": {"check": {"function": "is_not_null", "arguments": {"column": "addr.zip"}}},
            },
            {"type": "sql", "query": "SELECT COUNT(*) FROM {object}", "mustBe": 0},
        ],
        ids=["custom_dqx_with_check", "sql"],
    )
    def test_nested_property_quality_entry_is_skipped_with_warning(self, generator, caplog, quality):
        contract_dict = self.create_basic_contract(
            properties=[
                {
                    "name": "addr",
                    "logicalType": "object",
                    "physicalType": "STRUCT<zip: STRING>",
                    "properties": [
                        {"name": "zip", "logicalType": "string", "physicalType": "STRING", "quality": [quality]}
                    ],
                }
            ]
        )

        rules, warnings = self._generate_with_warnings(generator, caplog, contract_dict)

        assert rules == []
        assert warnings == [
            f"Skipping type '{quality['type']}' quality entry on property 'addr.zip' in schema 'test_table' "
            "(description: ''): quality entries on nested properties are not supported yet."
        ]

    def test_each_warning_names_its_schema(self, generator, caplog):
        contract_dict = self.create_basic_contract(
            schema_name="orders", properties=[{"name": "order_id", "physicalType": "STRING", "quality": [self._SODA]}]
        )
        contract_dict["schema"].append(
            {
                "name": "customers",
                "physicalType": "table",
                "properties": [{"name": "customer_id", "physicalType": "STRING", "quality": [self._SODA]}],
            }
        )

        _, warnings = self._generate_with_warnings(generator, caplog, contract_dict)

        assert [message.split(" (description")[0] for message in warnings] == [
            "Skipping type 'custom' quality entry on property 'order_id' in schema 'orders'",
            "Skipping type 'custom' quality entry on property 'customer_id' in schema 'customers'",
        ]

    def test_each_skipped_entry_is_warned_once(self, generator, caplog):
        contract_dict = self._qty_contract(
            [
                {"type": "custom", "engine": "soda", "description": "first"},
                {"type": "great_expectations", "description": "second"},
            ]
        )
        contract_dict["schema"][0]["quality"] = [{"type": "custom", "engine": "soda", "description": "third"}]

        _, warnings = self._generate_with_warnings(generator, caplog, contract_dict)

        assert len(warnings) == 3
        assert all(f"'{desc}'" in message for desc, message in zip(["first", "second", "third"], warnings))
        assert "schema 'test_table' (description" in warnings[2]

    def test_description_control_characters_are_escaped_in_warning(self, generator, caplog):
        quality = {"type": "custom", "engine": "soda", "description": "line one\nline two\r"}

        _, warnings = self._generate_with_warnings(generator, caplog, self._qty_contract([quality]))

        assert len(warnings) == 1
        assert "(description: 'line one\\nline two\\r')" in warnings[0]
        assert "\n" not in warnings[0] and "\r" not in warnings[0]

    def test_long_description_is_trimmed_in_warning(self, generator, caplog):
        quality = {"type": "custom", "engine": "soda", "description": "x" * 200}

        _, warnings = self._generate_with_warnings(generator, caplog, self._qty_contract([quality]))

        assert len(warnings) == 1
        assert f"(description: '{'x' * 117}...')" in warnings[0]


class TestDataContractGeneratorLibraryRules(DataContractGeneratorTestBase):
    """Tests for type: library quality metric dispatch and warn-and-skip handling."""

    _SUPPORTED_METRICS_TEXT = "rowCount, nullValues, missingValues, invalidValues, duplicateValues"

    def test_unrecognized_metric_on_property_is_skipped_with_warning(self, generator, caplog):
        """A type: library entry with an unrecognized metric is skipped; no rule is generated."""
        contract_dict = self.create_contract_with_quality(
            property_name="email",
            logical_type="string",
            quality_checks=[{"type": "library", "metric": "notARealMetric"}],
        )
        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            with caplog.at_level(logging.WARNING):
                rules = generator.generate_rules_from_contract(
                    contract_file=temp_path,
                    generate_predefined_rules=False,
                    process_text_rules=False,
                    generate_schema_validation=False,
                )

            assert rules == []
            assert "Unrecognized library metric 'notARealMetric'" in caplog.text
            assert "property 'email'" in caplog.text
            assert "schema 'test_table'" in caplog.text
            assert self._SUPPORTED_METRICS_TEXT in caplog.text
        finally:
            os.unlink(temp_path)

    def test_missing_metric_on_property_is_skipped_with_warning(self, generator, caplog):
        """A type: library entry with no 'metric' field is skipped, not raised."""
        contract_dict = self.create_contract_with_quality(
            property_name="email",
            logical_type="string",
            quality_checks=[{"type": "library"}],
        )
        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            with caplog.at_level(logging.WARNING):
                rules = generator.generate_rules_from_contract(
                    contract_file=temp_path,
                    generate_predefined_rules=False,
                    process_text_rules=False,
                    generate_schema_validation=False,
                )

            assert rules == []
            assert "Missing 'metric' on type: library quality entry" in caplog.text
            assert "property 'email'" in caplog.text
            assert self._SUPPORTED_METRICS_TEXT in caplog.text
        finally:
            os.unlink(temp_path)

    def test_unrecognized_metric_on_schema_omits_property_clause(self, generator, caplog):
        """A schema-level type: library entry's warning omits the property clause entirely."""
        contract_dict = self.create_basic_contract(
            schema_name="orders",
            properties=[{"name": "order_id", "physicalType": "STRING"}],
        )
        contract_dict["schema"][0]["quality"] = [{"type": "library", "metric": "bogusMetric"}]
        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            with caplog.at_level(logging.WARNING):
                rules = generator.generate_rules_from_contract(
                    contract_file=temp_path,
                    generate_predefined_rules=False,
                    process_text_rules=False,
                    generate_schema_validation=False,
                )

            assert rules == []
            assert "Unrecognized library metric 'bogusMetric'" in caplog.text
            assert "schema 'orders'" in caplog.text
            assert "property" not in caplog.text
        finally:
            os.unlink(temp_path)

    def test_missing_metric_on_schema_is_skipped_with_warning(self, generator, caplog):
        """A schema-level type: library entry missing 'metric' is skipped, not raised."""
        contract_dict = self.create_basic_contract(
            schema_name="orders",
            properties=[{"name": "order_id", "physicalType": "STRING"}],
        )
        contract_dict["schema"][0]["quality"] = [{"type": "library"}]
        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            with caplog.at_level(logging.WARNING):
                rules = generator.generate_rules_from_contract(
                    contract_file=temp_path,
                    generate_predefined_rules=False,
                    process_text_rules=False,
                    generate_schema_validation=False,
                )

            assert rules == []
            assert "Missing 'metric' on type: library quality entry" in caplog.text
            assert "schema 'orders'" in caplog.text
        finally:
            os.unlink(temp_path)

    def test_recognized_metric_does_not_raise_and_yields_no_rule_yet(self, generator, caplog):
        """A recognized metric name (e.g. nullValues) is accepted without warning.

        Per-metric rule construction lands with each metric's own ticket; nullValues now has one
        (see TestDataContractGeneratorLibraryRulesNullValues), so it generates a rule here too.
        """
        contract_dict = self.create_contract_with_quality(
            property_name="email",
            logical_type="string",
            quality_checks=[{"type": "library", "metric": "nullValues", "mustBe": 0}],
        )
        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            with caplog.at_level(logging.WARNING):
                rules = generator.generate_rules_from_contract(
                    contract_file=temp_path,
                    generate_predefined_rules=False,
                    process_text_rules=False,
                    generate_schema_validation=False,
                )

            assert len(rules) == 1
            assert "nullValues" not in caplog.text
        finally:
            os.unlink(temp_path)

    def test_omitted_type_with_metric_set_is_still_recognized(self, generator):
        """Per ODCS, `type` "can be omitted, if a metric property is defined" -- every library
        example in the spec omits it. An entry with no `type` at all but a recognized `metric`
        must still be processed as a library rule, not silently dropped."""
        contract_dict = self.create_contract_with_quality(
            property_name="email",
            logical_type="string",
            quality_checks=[{"metric": "nullValues", "mustBe": 0}],
        )
        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            rules = generator.generate_rules_from_contract(
                contract_file=temp_path,
                generate_predefined_rules=False,
                process_text_rules=False,
                generate_schema_validation=False,
            )

            assert len(rules) == 1
            assert rules[0]["check"] == {"function": "is_not_null", "arguments": {"column": "email"}}
        finally:
            os.unlink(temp_path)

    def test_explicit_non_library_type_is_not_treated_as_library_rule(self, generator):
        """An entry with a `type` set to something other than 'library' (e.g. an explicit DQX
        implementation entry) is left alone by the library-metric path even if it happens to
        carry a `metric`-shaped field."""
        contract_dict = self.create_contract_with_quality(
            property_name="email",
            logical_type="string",
            quality_checks=[{"type": "text", "description": "some text expectation"}],
        )
        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            rules = generator.generate_rules_from_contract(
                contract_file=temp_path,
                generate_predefined_rules=False,
                process_text_rules=False,
                generate_schema_validation=False,
            )

            assert rules == []
        finally:
            os.unlink(temp_path)

    def test_mixed_valid_and_malformed_library_entries_preserve_other_rules(self, generator, caplog):
        """One malformed type: library entry never blocks the rest of the contract's rules."""
        contract_dict = {
            "kind": "DataContract",
            "apiVersion": "v3.0.2",
            "id": "urn:datacontract:test:mixed",
            "name": "Mixed Rule Sources Contract",
            "version": "1.0.0",
            "status": "active",
            "schema": [
                {
                    "name": "customers",
                    "physicalType": "table",
                    "properties": [
                        {
                            "name": "customer_id",
                            "physicalType": "STRING",
                            "logicalType": "string",
                            "required": True,
                        },
                        {
                            "name": "email",
                            "physicalType": "STRING",
                            "logicalType": "string",
                            "quality": [
                                {"type": "library"},
                                {"type": "library", "metric": "notARealMetric"},
                                {
                                    "type": "custom",
                                    "engine": "dqx",
                                    "implementation": {
                                        "name": "email_not_empty",
                                        "criticality": "error",
                                        "check": {
                                            "function": "is_not_null_and_not_empty",
                                            "arguments": {"column": "email"},
                                        },
                                    },
                                },
                            ],
                        },
                    ],
                }
            ],
        }
        temp_path = self.create_test_contract_file(custom_contract=contract_dict)

        try:
            with caplog.at_level(logging.WARNING):
                rules = generator.generate_rules_from_contract(
                    contract_file=temp_path,
                    generate_predefined_rules=True,
                    process_text_rules=False,
                    generate_schema_validation=True,
                )
            self._assert_mixed_library_rules_preserved(rules, caplog)
        finally:
            os.unlink(temp_path)

    @staticmethod
    def _assert_mixed_library_rules_preserved(rules, caplog):
        """Assert other rule sources still generated despite malformed library entries."""
        rule_types = {rule["user_metadata"].get("rule_type") for rule in rules}
        assert rule_types == {"schema_validation", "predefined", "explicit"}

        not_null_rules = [r for r in rules if r["name"] == "customer_id_is_null"]
        assert len(not_null_rules) == 1

        explicit_rules = [r for r in rules if r["name"] == "email_not_empty"]
        assert len(explicit_rules) == 1

        assert "Missing 'metric' on type: library quality entry" in caplog.text
        assert "Unrecognized library metric 'notARealMetric'" in caplog.text


class LibraryMetricTestBase(DataContractGeneratorTestBase):
    """Shared helpers for type: library metric tests."""

    def _property_contract(self, entries: list[dict], property_name: str = "email") -> dict:
        return self.create_contract_with_quality(
            property_name=property_name, logical_type="string", quality_checks=entries
        )

    def _schema_contract(self, entries: list[dict], schema_name: str = "orders") -> dict:
        contract_dict = self.create_basic_contract(
            schema_name=schema_name,
            properties=[
                {"name": "order_id", "physicalType": "STRING"},
                {"name": "line_no", "physicalType": "INT"},
            ],
        )
        contract_dict["schema"][0]["quality"] = entries
        return contract_dict

    def _generate(self, generator, contract_dict: dict, **kwargs) -> list[dict]:
        temp_path = self.create_test_contract_file(custom_contract=contract_dict)
        options = {
            "generate_predefined_rules": False,
            "process_text_rules": False,
            "generate_schema_validation": False,
            **kwargs,
        }
        try:
            return generator.generate_rules_from_contract(contract_file=temp_path, **options)
        finally:
            os.unlink(temp_path)

    def _single_rule(self, generator, contract_dict: dict) -> dict:
        rules = self._generate(generator, contract_dict)
        assert len(rules) == 1, rules
        return rules[0]


_EXACT_FIT_FUNCTIONS = [
    ("mustBe", "is_aggr_equal"),
    ("mustNotBe", "is_aggr_not_equal"),
    ("mustBeGreaterOrEqualTo", "is_aggr_not_less_than"),
    ("mustBeLessOrEqualTo", "is_aggr_not_greater_than"),
]

# threshold field, value, expected violation SQL for a measure written as M
_FALLBACK_THRESHOLDS = [
    ("mustBeGreaterThan", 5, "M <= 5"),
    ("mustBeLessThan", 5, "M >= 5"),
    ("mustBeBetween", [1, 5], "NOT (M >= 1 AND M <= 5)"),
    ("mustNotBeBetween", [1, 5], "(M >= 1 AND M <= 5)"),
]

_ALL_THRESHOLDS = [(field, 3) for field, _ in _EXACT_FIT_FUNCTIONS] + [
    (field, value) for field, value, _ in _FALLBACK_THRESHOLDS
]

_PROPERTY_METRIC_ENTRIES = [
    {"metric": "nullValues"},
    {"metric": "missingValues", "arguments": {"missingValues": ["", "N/A"]}},
    {"metric": "invalidValues", "arguments": {"validValues": ["a", "b"], "pattern": "^[a-z]$"}},
    {"metric": "duplicateValues"},
]


class TestDataContractGeneratorLibraryRulesDispatch(LibraryMetricTestBase):
    """Recognition of library entries and generator-level switches."""

    def test_deprecated_rule_key_is_accepted_as_metric(self, generator):
        """ODCS 3.0.x contracts use the deprecated 'rule' key instead of 'metric'."""
        rule = self._single_rule(generator, self._property_contract([{"rule": "nullValues", "mustBe": 0}]))

        assert rule["check"] == {"function": "is_not_null", "arguments": {"column": "email"}}
        assert rule["user_metadata"]["metric"] == "nullValues"

    def test_process_library_rules_false_skips_library_entries(self, generator):
        contract_dict = self._property_contract([{"metric": "nullValues", "mustBe": 0}])

        assert self._generate(generator, contract_dict, process_library_rules=False) == []

    def test_row_filter_custom_property_scopes_library_rule(self, generator):
        """A row_filter custom property is honoured on library entries, as it is on explicit rules."""
        entry = {
            "metric": "nullValues",
            "mustBeLessOrEqualTo": 5,
            "customProperties": [{"property": "row_filter", "value": "country = 'UK'"}],
        }
        rule = self._single_rule(generator, self._property_contract([entry]))

        assert rule["filter"] == "country = 'UK'"
        assert "row_filter" not in rule["check"]["arguments"]

    def test_rule_without_row_filter_has_no_filter_key(self, generator):
        rule = self._single_rule(generator, self._property_contract([{"metric": "nullValues", "mustBe": 0}]))

        assert "filter" not in rule

    @pytest.mark.parametrize("entry", _PROPERTY_METRIC_ENTRIES, ids=lambda e: e["metric"])
    @pytest.mark.parametrize("threshold_field, value", _ALL_THRESHOLDS)
    @pytest.mark.parametrize("unit", ["rows", "percent"])
    def test_property_metrics_never_emit_star_column_or_row_filter(
        self, generator, entry, threshold_field, value, unit
    ):
        """Property-level metrics fold their predicate into the aggregated column rather than
        combining column '*' with a row_filter, and every generated rule is serializable."""
        rules = self._generate(generator, self._property_contract([{**entry, threshold_field: value, "unit": unit}]))

        assert len(rules) == 1
        arguments = rules[0]["check"]["arguments"]
        assert arguments.get("column") != "*"
        assert "row_filter" not in arguments
        assert yaml.safe_load(yaml.safe_dump(rules)) == rules
        assert rules[0]["name"] == f"email_{entry['metric']}_{threshold_field}"

    def test_two_entries_expressing_a_range_get_distinct_names(self, generator):
        contract_dict = self._property_contract(
            [
                {"metric": "nullValues", "mustBeGreaterOrEqualTo": 1},
                {"metric": "nullValues", "mustBeLessOrEqualTo": 5},
            ]
        )
        names = [rule["name"] for rule in self._generate(generator, contract_dict)]

        assert names == ["email_nullValues_mustBeGreaterOrEqualTo", "email_nullValues_mustBeLessOrEqualTo"]

    def test_entries_with_the_same_metric_and_threshold_field_get_distinct_names(self, generator):
        contract_dict = self._property_contract(
            [
                {"metric": "nullValues", "mustBeLessOrEqualTo": 5},
                {"metric": "nullValues", "mustBeLessOrEqualTo": 10, "unit": "percent"},
            ]
        )
        names = [rule["name"] for rule in self._generate(generator, contract_dict)]

        assert names == ["email_nullValues_mustBeLessOrEqualTo", "email_nullValues_mustBeLessOrEqualTo_2"]


class TestDataContractGeneratorLibraryRulesThresholds(LibraryMetricTestBase):
    """Threshold validation shared by every metric."""

    @pytest.mark.parametrize("value", ["abc", [1, 2], "0 OR 1=1", True, False])
    @pytest.mark.parametrize("threshold_field", ["mustBe", "mustNotBe"])
    def test_non_numeric_untyped_threshold_is_skipped_with_warning(self, generator, caplog, threshold_field, value):
        """mustBe/mustNotBe are untyped in the ODCS model; anything that is not a number is rejected
        rather than interpolated into SQL."""
        entry = {"metric": "nullValues", threshold_field: value, "unit": "percent"}
        with caplog.at_level(logging.WARNING):
            rules = self._generate(generator, self._property_contract([entry]))

        assert rules == []
        assert f"'{threshold_field}' must be a number" in caplog.text

    def test_numeric_string_threshold_is_normalized(self, generator):
        rule = self._single_rule(generator, self._property_contract([{"metric": "nullValues", "mustNotBe": "3"}]))

        assert rule["check"]["arguments"]["limit"] == 3

    def test_numeric_string_zero_uses_row_level_check(self, generator):
        rule = self._single_rule(generator, self._property_contract([{"metric": "nullValues", "mustBe": "0"}]))

        assert rule["check"]["function"] == "is_not_null"

    def test_reversed_range_is_skipped_with_warning(self, generator, caplog):
        with caplog.at_level(logging.WARNING):
            rules = self._generate(
                generator, self._property_contract([{"metric": "nullValues", "mustBeBetween": [5, 1]}])
            )

        assert rules == []
        assert "'mustBeBetween' must be a list of two numbers, smallest first" in caplog.text

    def test_no_threshold_field_set_is_skipped_with_warning(self, generator, caplog):
        with caplog.at_level(logging.WARNING):
            rules = self._generate(generator, self._property_contract([{"metric": "nullValues"}]))

        assert rules == []
        assert "nullValues entry on property 'email' in schema 'test_table' has no recognized threshold field" in (
            caplog.text
        )

    @pytest.mark.parametrize("unit", ["percentage", "ROWS", "count"])
    def test_unrecognized_unit_is_skipped_with_warning(self, generator, caplog, unit):
        """An unknown unit is never silently treated as rows."""
        with caplog.at_level(logging.WARNING):
            rules = self._generate(
                generator, self._property_contract([{"metric": "nullValues", "mustBeLessOrEqualTo": 5, "unit": unit}])
            )

        assert rules == []
        assert f"unrecognized unit '{unit}'" in caplog.text

    def test_zero_must_be_does_not_validate_unit(self, generator):
        """Zero rows and zero percent are the same fact, so mustBe: 0 ignores the unit."""
        rule = self._single_rule(
            generator, self._property_contract([{"metric": "nullValues", "mustBe": 0, "unit": "percentage"}])
        )

        assert rule["check"]["function"] == "is_not_null"


class TestDataContractGeneratorLibraryRulesRowCount(LibraryMetricTestBase):
    """rowCount: a schema-level count of rows."""

    def test_must_be_generates_is_aggr_equal_with_lineage_metadata(self, generator):
        rule = self._single_rule(generator, self._schema_contract([{"metric": "rowCount", "mustBe": 100}]))

        assert rule["name"] == "orders_rowCount_mustBe"
        assert rule["check"] == {
            "function": "is_aggr_equal",
            "arguments": {"column": "*", "aggr_type": "count", "limit": 100},
        }
        assert rule["user_metadata"] == {
            "contract_id": "test",
            "contract_version": "1.0.0",
            "odcs_version": "v3.0.2",
            "schema": "orders",
            "rule_type": "metric",
            "metric": "rowCount",
            "threshold_field": "mustBe",
            "unit": "rows",
            "dimension": "completeness",
        }

    @pytest.mark.parametrize("threshold_field, function", _EXACT_FIT_FUNCTIONS)
    def test_exact_fit_thresholds_use_aggregate_checks(self, generator, threshold_field, function):
        rule = self._single_rule(generator, self._schema_contract([{"metric": "rowCount", threshold_field: 10}]))

        assert rule["check"] == {"function": function, "arguments": {"column": "*", "aggr_type": "count", "limit": 10}}

    @pytest.mark.parametrize("threshold_field, value, violation", _FALLBACK_THRESHOLDS)
    def test_strict_and_range_thresholds_fall_back_to_sql_query(self, generator, threshold_field, value, violation):
        """Range bounds are inclusive on both ends."""
        rule = self._single_rule(generator, self._schema_contract([{"metric": "rowCount", threshold_field: value}]))

        assert rule["check"] == {
            "function": "sql_query",
            "arguments": {
                "query": f"SELECT {violation.replace('M', 'COUNT(*)')} AS condition FROM {{{{ input_view }}}}",
                "condition_column": "condition",
            },
        }

    def test_percent_unit_is_skipped_with_warning(self, generator, caplog):
        with caplog.at_level(logging.WARNING):
            rules = self._generate(
                generator, self._schema_contract([{"metric": "rowCount", "mustBe": 5, "unit": "percent"}])
            )

        assert rules == []
        assert "unrecognized unit 'percent'; expected rows" in caplog.text

    def test_property_level_entry_is_skipped_with_warning(self, generator, caplog):
        with caplog.at_level(logging.WARNING):
            rules = self._generate(generator, self._property_contract([{"metric": "rowCount", "mustBe": 5}]))

        assert rules == []
        assert "rowCount is a schema-level metric" in caplog.text

    def test_severity_and_dimension_are_passed_through(self, generator):
        rule = self._single_rule(
            generator,
            self._schema_contract(
                [{"metric": "rowCount", "mustBe": 5, "severity": "critical", "dimension": "accuracy"}]
            ),
        )

        assert rule["user_metadata"]["severity"] == "critical"
        assert rule["user_metadata"]["dimension"] == "accuracy"


class TestDataContractGeneratorLibraryRulesNullValues(LibraryMetricTestBase):
    """nullValues: rows where the property is NULL."""

    def test_must_be_zero_generates_row_level_is_not_null(self, generator):
        rule = self._single_rule(generator, self._property_contract([{"metric": "nullValues", "mustBe": 0}]))

        assert rule["name"] == "email_nullValues_mustBe"
        assert rule["check"] == {"function": "is_not_null", "arguments": {"column": "email"}}
        assert rule["user_metadata"]["field"] == "email"
        assert rule["user_metadata"]["dimension"] == "completeness"

    @pytest.mark.parametrize("threshold_field, function", _EXACT_FIT_FUNCTIONS[1:])
    def test_rows_unit_counts_an_indicator_column(self, generator, threshold_field, function):
        rule = self._single_rule(generator, self._property_contract([{"metric": "nullValues", threshold_field: 5}]))

        assert rule["check"] == {
            "function": function,
            "arguments": {"column": "(CASE WHEN `email` IS NULL THEN 1 END)", "aggr_type": "count", "limit": 5},
        }

    def test_percent_unit_averages_an_indicator_column(self, generator):
        rule = self._single_rule(
            generator, self._property_contract([{"metric": "nullValues", "mustBeLessOrEqualTo": 5, "unit": "percent"}])
        )

        assert rule["check"] == {
            "function": "is_aggr_not_greater_than",
            "arguments": {
                "column": "(CASE WHEN `email` IS NULL THEN 100.0 ELSE 0.0 END)",
                "aggr_type": "avg",
                "limit": 5,
            },
        }

    @pytest.mark.parametrize("threshold_field, value, violation", _FALLBACK_THRESHOLDS)
    def test_rows_fallback_counts_bad_rows_over_the_whole_view(self, generator, threshold_field, value, violation):
        rule = self._single_rule(generator, self._property_contract([{"metric": "nullValues", threshold_field: value}]))

        measure = "COUNT(CASE WHEN `email` IS NULL THEN 1 END)"
        assert rule["check"]["arguments"] == {
            "query": f"SELECT {violation.replace('M', measure)} AS condition FROM {{{{ input_view }}}}",
            "condition_column": "condition",
        }

    def test_percent_fallback_coalesces_empty_input_to_zero(self, generator):
        """AVG over zero rows is NULL; a NULL condition would fail the whole run."""
        rule = self._single_rule(
            generator, self._property_contract([{"metric": "nullValues", "mustBeLessThan": 5, "unit": "percent"}])
        )

        measure = "COALESCE(AVG(CASE WHEN `email` IS NULL THEN 100.0 ELSE 0.0 END), 0.0)"
        assert rule["check"]["arguments"]["query"] == f"SELECT {measure} >= 5 AS condition FROM {{{{ input_view }}}}"

    def test_property_needing_quoting_is_backtick_quoted(self, generator):
        rule = self._single_rule(
            generator, self._property_contract([{"metric": "nullValues", "mustNotBe": 1}], property_name="e-mail")
        )

        assert rule["check"]["arguments"]["column"] == "(CASE WHEN `e-mail` IS NULL THEN 1 END)"

    def test_schema_level_entry_is_skipped_with_warning(self, generator, caplog):
        with caplog.at_level(logging.WARNING):
            rules = self._generate(generator, self._schema_contract([{"metric": "nullValues", "mustBe": 0}]))

        assert rules == []
        assert "nullValues is a property-level metric" in caplog.text


class TestDataContractGeneratorLibraryRulesMissingValues(LibraryMetricTestBase):
    """missingValues: NULL plus contract-supplied sentinel values."""

    def test_must_be_zero_generates_null_and_sentinel_row_level_rules(self, generator):
        entry = {"metric": "missingValues", "mustBe": 0, "arguments": {"missingValues": [None, "", "N/A"]}}
        rules = self._generate(generator, self._property_contract([entry]))

        assert [(rule["name"], rule["check"]) for rule in rules] == [
            ("email_missingValues_mustBe_null", {"function": "is_not_null", "arguments": {"column": "email"}}),
            (
                "email_missingValues_mustBe_sentinel",
                {
                    "function": "is_not_in_list",
                    "arguments": {"column": "email", "forbidden": ["''", "'N/A'"], "case_sensitive": True},
                },
            ),
        ]

    @pytest.mark.parametrize("sentinels", [[None], ["N/A"]])
    def test_null_is_always_checked_at_must_be_zero(self, generator, sentinels):
        entry = {"metric": "missingValues", "mustBe": 0, "arguments": {"missingValues": sentinels}}
        rules = self._generate(generator, self._property_contract([entry]))

        assert rules[0]["check"] == {"function": "is_not_null", "arguments": {"column": "email"}}
        assert len(rules) == (1 if sentinels == [None] else 2)

    def test_non_zero_threshold_counts_null_or_sentinel_rows(self, generator):
        entry = {"metric": "missingValues", "mustBeLessOrEqualTo": 5, "arguments": {"missingValues": ["", "N/A"]}}
        rule = self._single_rule(generator, self._property_contract([entry]))

        assert (
            rule["check"]["arguments"]["column"] == "(CASE WHEN `email` IS NULL OR `email` IN ('', 'N/A') THEN 1 END)"
        )

    @pytest.mark.parametrize(
        "arguments",
        [None, {"missingValues": "N/A"}, {"missingValues": []}, {"missingValues": [{"nested": 1}]}],
    )
    def test_unusable_arguments_are_skipped_with_warning(self, generator, caplog, arguments):
        entry = {"metric": "missingValues", "mustBe": 0}
        if arguments is not None:
            entry["arguments"] = arguments
        with caplog.at_level(logging.WARNING):
            rules = self._generate(generator, self._property_contract([entry]))

        assert rules == []
        assert "'arguments.missingValues' must be a non-empty list of scalar values" in caplog.text


class TestDataContractGeneratorLibraryRulesInvalidValues(LibraryMetricTestBase):
    """invalidValues: values outside an allowlist and/or not matching a pattern."""

    def test_must_be_zero_generates_one_row_level_rule_per_mechanism(self, generator):
        entry = {"metric": "invalidValues", "mustBe": 0, "arguments": {"validValues": ["a", 1], "pattern": "^[a-z]$"}}
        rules = self._generate(generator, self._property_contract([entry]))

        assert [(rule["name"], rule["check"]) for rule in rules] == [
            (
                "email_invalidValues_mustBe_allowed",
                {
                    "function": "is_in_list",
                    "arguments": {"column": "email", "allowed": ["'a'", 1], "case_sensitive": True},
                },
            ),
            (
                "email_invalidValues_mustBe_pattern",
                {"function": "regex_match", "arguments": {"column": "email", "regex": "^[a-z]$"}},
            ),
        ]

    def test_non_zero_threshold_combines_both_mechanisms_into_one_rule(self, generator):
        """A row failing both the allowlist and the pattern is counted once, against one threshold."""
        entry = {
            "metric": "invalidValues",
            "mustBeLessOrEqualTo": 5,
            "arguments": {"validValues": ["a", 1], "pattern": "^[a-z]$"},
        }
        rule = self._single_rule(generator, self._property_contract([entry]))

        assert rule["check"]["arguments"]["column"] == (
            "(CASE WHEN `email` NOT IN ('a', 1) OR NOT (`email` RLIKE '^[a-z]$') THEN 1 END)"
        )

    def test_backslashes_are_escaped_identically_on_both_renderings(self, generator):
        """The row-level and aggregate renderings share one literal escaper."""
        values = {"validValues": ["C:\\temp", "\\N"]}
        zero = self._generate(
            generator, self._property_contract([{"metric": "invalidValues", "mustBe": 0, "arguments": values}])
        )
        non_zero = self._single_rule(
            generator, self._property_contract([{"metric": "invalidValues", "mustNotBe": 0, "arguments": values}])
        )

        allowed = zero[0]["check"]["arguments"]["allowed"]
        assert allowed == ["'C:\\\\temp'", "'\\\\N'"]
        assert f"NOT IN ({', '.join(allowed)})" in non_zero["check"]["arguments"]["column"]

    def test_sql_keyword_literals_are_accepted_for_every_unit(self, generator):
        """Literals such as CDC operation codes do not trip the SQL safety check on the percent path."""
        entries = [
            {
                "metric": "invalidValues",
                "mustBeLessThan": 5,
                "unit": unit,
                "arguments": {"validValues": ["INSERT", "UPDATE", "DELETE"]},
            }
            for unit in ("rows", "percent")
        ]
        rules = self._generate(generator, self._property_contract(entries))

        assert [rule["check"]["function"] for rule in rules] == ["sql_query", "sql_query"]
        assert "NOT IN ('INSERT', 'UPDATE', 'DELETE')" in rules[1]["check"]["arguments"]["query"]

    @pytest.mark.parametrize(
        "pattern, reason",
        [
            ("a" * 201, "is longer than 200 characters"),
            ("(a+)+", "catastrophic backtracking risk"),
            ("(a|a)*", "catastrophic backtracking risk"),
            # Nested repetition the previous single-level heuristic let through.
            ("((a+))+", "catastrophic backtracking risk"),
            ("(\\w+\\s?)+$", "catastrophic backtracking risk"),
            ("(a{1,9})+", "catastrophic backtracking risk"),
            ("[unclosed", "is not a valid regular expression"),
            ("a{x}", "is not a valid regular expression"),
            ("^\\p{L+$", "is not a valid regular expression"),  # unclosed Unicode class
            # Python accepts these, but Spark's Java regex engine rejects them at apply time.
            ("(?P<code>[A-Z]+)", "uses Python-only regex syntax"),
            ("a{,3}", "uses Python-only regex syntax"),
        ],
    )
    def test_unsafe_or_invalid_pattern_is_ignored_with_warning(self, generator, caplog, pattern, reason):
        entry = {"metric": "invalidValues", "mustBe": 0, "arguments": {"pattern": pattern}}
        with caplog.at_level(logging.WARNING):
            rules = self._generate(generator, self._property_contract([entry]))

        assert rules == []
        assert reason in caplog.text
        assert "has neither a usable 'arguments.validValues' list nor a usable 'arguments.pattern'" in caplog.text

    @pytest.mark.parametrize(
        "pattern",
        [
            "^\\p{L}+$",  # Unicode class
            "^\\d++$",  # possessive quantifier (Python 3.11+ only)
            "(?>ab)c",  # atomic group
            "(?<year>\\d{4})-\\d{2}",  # Java named group
            "a(?i)b",  # mid-pattern inline flag (Python 3.11+ rejects it)
            "^(\\d{3})+$",  # exact-count repetition inside a repeated group cannot backtrack
        ],
    )
    def test_java_regex_pattern_is_accepted(self, generator, pattern):
        """Spark evaluates patterns as Java regex, so Java syntax is accepted on every Python version."""
        entry = {"metric": "invalidValues", "mustBe": 0, "arguments": {"pattern": pattern}}
        rule = self._single_rule(generator, self._property_contract([entry]))

        assert rule["check"] == {"function": "regex_match", "arguments": {"column": "email", "regex": pattern}}

    def test_missing_arguments_are_skipped_with_warning(self, generator, caplog):
        with caplog.at_level(logging.WARNING):
            rules = self._generate(generator, self._property_contract([{"metric": "invalidValues", "mustBe": 0}]))

        assert rules == []
        assert "has neither a usable 'arguments.validValues' list nor a usable 'arguments.pattern'" in caplog.text


class TestDataContractGeneratorLibraryRulesDuplicateValues(LibraryMetricTestBase):
    """duplicateValues: distinct values (or key combinations) that recur."""

    _DUPLICATE_COUNT = (
        "(SELECT COUNT(*) FROM (SELECT 1 FROM {{ input_view }} WHERE `email` IS NOT NULL "
        "GROUP BY `email` HAVING COUNT(*) > 1) AS dqx_dup_groups)"
    )

    def test_must_be_zero_generates_is_unique(self, generator):
        rule = self._single_rule(generator, self._property_contract([{"metric": "duplicateValues", "mustBe": 0}]))

        assert rule["name"] == "email_duplicateValues_mustBe"
        assert rule["check"] == {"function": "is_unique", "arguments": {"columns": ["email"]}}
        assert rule["user_metadata"]["dimension"] == "uniqueness"

    def test_schema_level_composite_key_generates_is_unique_across_columns(self, generator):
        entry = {"metric": "duplicateValues", "mustBe": 0, "arguments": {"properties": ["order_id", "line_no"]}}
        rule = self._single_rule(generator, self._schema_contract([entry]))

        assert rule["name"] == "orders_duplicateValues_mustBe"
        assert rule["check"] == {"function": "is_unique", "arguments": {"columns": ["order_id", "line_no"]}}
        assert rule["user_metadata"]["fields"] == '["order_id", "line_no"]'  # user_metadata is a string map
        assert "field" not in rule["user_metadata"]

    @pytest.mark.parametrize("threshold_field, value, violation", _FALLBACK_THRESHOLDS)
    def test_non_zero_threshold_selects_a_scalar_subquery_without_outer_from(
        self, generator, threshold_field, value, violation
    ):
        rule = self._single_rule(
            generator, self._property_contract([{"metric": "duplicateValues", threshold_field: value}])
        )

        assert (
            rule["check"]["arguments"]["query"]
            == f"SELECT {violation.replace('M', self._DUPLICATE_COUNT)} AS condition"
        )

    def test_percent_divides_by_row_count_and_coalesces_empty_input(self, generator):
        rule = self._single_rule(
            generator,
            self._property_contract([{"metric": "duplicateValues", "mustBeLessOrEqualTo": 5, "unit": "percent"}]),
        )

        measure = (
            f"COALESCE(100.0 * {self._DUPLICATE_COUNT} / NULLIF((SELECT COUNT(*) FROM {{{{ input_view }}}}), 0), 0.0)"
        )
        assert rule["check"]["arguments"]["query"] == f"SELECT {measure} > 5 AS condition"

    @pytest.mark.parametrize("properties", [None, "order_id", [], ["order_id", 1]])
    def test_unusable_composite_key_is_skipped_with_warning(self, generator, caplog, properties):
        entry = {"metric": "duplicateValues", "mustBe": 0}
        if properties is not None:
            entry["arguments"] = {"properties": properties}
        with caplog.at_level(logging.WARNING):
            rules = self._generate(generator, self._schema_contract([entry]))

        assert rules == []
        assert "'arguments.properties' must be a non-empty list of property name strings" in caplog.text


class TestDataContractGeneratorLibraryRulesRegressions(LibraryMetricTestBase):
    """Regressions for library-metric rules that were silently dropped, partial or missing metadata."""

    def test_property_named_after_a_blocked_keyword_still_generates(self, generator):
        """A bare keyword such as delete made is_sql_query_safe reject the query; quoting it keeps the rule."""
        entry = {"metric": "missingValues", "mustBeLessThan": 5, "arguments": {"missingValues": [""]}}
        rule = self._single_rule(generator, self._property_contract([entry], property_name="delete"))

        assert rule["check"]["function"] == "sql_query"
        assert "`delete` IS NULL" in rule["check"]["arguments"]["query"]

    def test_every_threshold_field_set_on_an_entry_is_enforced(self, generator):
        """A range given as two fields produces one rule per bound instead of dropping the second."""
        entry = {"metric": "rowCount", "mustBeGreaterOrEqualTo": 10, "mustBeLessOrEqualTo": 1000}
        rules = self._generate(generator, self._schema_contract([entry]))

        assert [(rule["name"], rule["check"]["function"], rule["check"]["arguments"]["limit"]) for rule in rules] == [
            ("orders_rowCount_mustBeGreaterOrEqualTo", "is_aggr_not_less_than", 10),
            ("orders_rowCount_mustBeLessOrEqualTo", "is_aggr_not_greater_than", 1000),
        ]

    def test_an_invalid_threshold_field_does_not_drop_the_valid_ones(self, generator, caplog):
        # mustBe is untyped on the ODCS model (the typed fields are validated by the model itself).
        entry = {"metric": "rowCount", "mustBe": "ten", "mustBeLessOrEqualTo": 1000}
        with caplog.at_level(logging.WARNING):
            rules = self._generate(generator, self._schema_contract([entry]))

        assert [rule["name"] for rule in rules] == ["orders_rowCount_mustBeLessOrEqualTo"]
        assert "'mustBe' must be a number" in caplog.text

    def test_unrecognized_unit_warns_once_and_keeps_the_zero_check(self, generator, caplog):
        """mustBe: 0 is unit-independent; the unit-dependent thresholds are skipped with a single warning."""
        entry = {"metric": "nullValues", "mustBe": 0, "mustBeLessThan": 5, "mustBeLessOrEqualTo": 5, "unit": "pct"}
        with caplog.at_level(logging.WARNING):
            rules = self._generate(generator, self._property_contract([entry]))

        assert [rule["check"]["function"] for rule in rules] == ["is_not_null"]
        assert caplog.text.count("unrecognized unit 'pct'") == 1
        assert "skipping its thresholds other than mustBe: 0" in caplog.text

    @pytest.mark.parametrize("value", [float("nan"), float("inf")])
    def test_non_finite_list_value_is_skipped_with_warning(self, generator, caplog, value):
        """NaN/infinity have no SQL literal; rendered bare they made the check unresolvable on every row."""
        entry = {"metric": "missingValues", "mustBeLessOrEqualTo": 5, "arguments": {"missingValues": [value, ""]}}
        with caplog.at_level(logging.WARNING):
            rules = self._generate(generator, self._property_contract([entry]))

        assert rules == []
        assert "finite numbers, strings or booleans" in caplog.text

    def test_owner_description_and_custom_properties_reach_library_rules(self, generator):
        """Library rules carry the entry's owner, description and customProperties, like explicit rules."""
        entry = {
            "metric": "nullValues",
            "mustBeLessOrEqualTo": 5,
            "description": "Emails present",
            "customProperties": [{"property": "owner", "value": "alice"}, {"property": "team", "value": "crm"}],
        }
        rule = self._single_rule(generator, self._property_contract([entry]))

        assert rule["owner"] == "alice"
        assert rule["user_metadata"]["team"] == "crm"
        assert rule["user_metadata"]["description"] == "Emails present"
        assert rule["user_metadata"]["rule_type"] == "metric"
        assert rule["user_metadata"]["field"] == "email"

    @pytest.mark.parametrize(
        "metric, arguments, zero_argument",
        [
            ("missingValues", {"missingValues": ["O'Brien"]}, "forbidden"),
            ("invalidValues", {"validValues": ["O'Brien"]}, "allowed"),
        ],
    )
    def test_single_quotes_in_list_values_are_backslash_escaped(self, generator, metric, arguments, zero_argument):
        """Spark concatenates 'O''Brien' into OBrien, so quotes are escaped as \\' on both renderings."""
        zero = self._generate(
            generator, self._property_contract([{"metric": metric, "mustBe": 0, "arguments": arguments}])
        )
        non_zero = self._single_rule(
            generator, self._property_contract([{"metric": metric, "mustBeLessThan": 5, "arguments": arguments}])
        )

        assert zero[-1]["check"]["arguments"][zero_argument] == ["'O\\'Brien'"]
        assert "IN ('O\\'Brien')" in non_zero["check"]["arguments"]["query"]

    def test_single_quotes_in_a_pattern_are_backslash_escaped(self, generator):
        """regex_match gets the raw pattern; the RLIKE rendering must decode to the same string."""
        arguments = {"pattern": "^[A-Za-z' ]+$"}
        zero = self._single_rule(
            generator, self._property_contract([{"metric": "invalidValues", "mustBe": 0, "arguments": arguments}])
        )
        non_zero = self._single_rule(
            generator,
            self._property_contract([{"metric": "invalidValues", "mustBeLessThan": 5, "arguments": arguments}]),
        )

        assert zero["check"]["arguments"]["regex"] == "^[A-Za-z' ]+$"
        assert "RLIKE '^[A-Za-z\\' ]+$'" in non_zero["check"]["arguments"]["query"]

    def test_integer_too_large_for_sql_is_skipped_without_failing_the_contract(self, generator, caplog):
        """math.isfinite raised OverflowError for a huge int, losing every rule in the contract."""
        entries = [{"metric": "nullValues", "mustBe": 10**400}, {"metric": "nullValues", "mustBe": 0}]
        with caplog.at_level(logging.WARNING):
            rule = self._single_rule(generator, self._property_contract(entries))

        assert rule["check"]["function"] == "is_not_null"
        assert "'mustBe' must be a number" in caplog.text

    def test_library_rule_names_do_not_collide_with_existing_names(self, generator):
        """Suffixes skip names already used by explicit rules or other library rules."""
        explicit = {
            "type": "custom",
            "engine": "dqx",
            "implementation": {
                "name": "email_nullValues_mustBeLessOrEqualTo_2",
                "check": {"function": "is_not_null", "arguments": {"column": "email"}},
            },
        }
        library = {"metric": "nullValues", "mustBeLessOrEqualTo": 5}
        rules = self._generate(generator, self._property_contract([explicit, library, library]))

        assert [rule["name"] for rule in rules] == [
            "email_nullValues_mustBeLessOrEqualTo_2",
            "email_nullValues_mustBeLessOrEqualTo",
            "email_nullValues_mustBeLessOrEqualTo_3",
        ]

    @pytest.mark.parametrize("dimension, expected", [("  validity ", "validity"), ("   ", "completeness")])
    def test_dimension_is_stripped_and_blank_falls_back_to_the_default(self, generator, dimension, expected):
        entry = {"metric": "nullValues", "mustBeLessOrEqualTo": 5, "dimension": dimension}
        rule = self._single_rule(generator, self._property_contract([entry]))

        assert rule["user_metadata"]["dimension"] == expected

    def test_unrecognized_unit_on_a_zero_only_entry_is_reported(self, generator, caplog):
        """The mustBe: 0 rule is kept, but the typo is still logged and not recorded as the unit."""
        entry = {"metric": "nullValues", "mustBe": 0, "unit": "percentage"}
        with caplog.at_level(logging.WARNING):
            rule = self._single_rule(generator, self._property_contract([entry]))

        assert rule["check"]["function"] == "is_not_null"
        assert rule["user_metadata"]["unit"] == "rows"
        assert "unrecognized unit 'percentage'" in caplog.text

    @pytest.mark.parametrize("raw, expected", [("12345678901234567890", 12345678901234567890), ("2.5", 2.5)])
    def test_numeric_string_threshold_keeps_its_exact_value(self, generator, raw, expected):
        """A float round-trip turned "12345678901234567890" into 12345678901234567168."""
        rule = self._single_rule(generator, self._schema_contract([{"metric": "rowCount", "mustBe": raw}]))

        assert rule["check"]["arguments"]["limit"] == expected


class TestDataContractGeneratorSeverityToCriticality(LibraryMetricTestBase):
    """ODCS severity on explicit and library quality entries maps to the rule criticality."""

    @staticmethod
    def _explicit(severity: str | None = None, criticality: str | None = None, name: str = "email_not_null") -> dict:
        implementation: dict = {
            "name": name,
            "check": {"function": "is_not_null", "arguments": {"column": "email"}},
        }
        if criticality is not None:
            implementation["criticality"] = criticality
        entry: dict = {"type": "custom", "engine": "dqx", "implementation": implementation}
        if severity is not None:
            entry["severity"] = severity
        return entry

    @staticmethod
    def _library(severity: str | None = None) -> dict:
        entry: dict = {"metric": "nullValues", "mustBe": 0}
        if severity is not None:
            entry["severity"] = severity
        return entry

    @pytest.mark.parametrize(
        "severity, expected",
        [
            ("error", "error"),
            ("critical", "error"),
            ("warn", "warn"),
            ("warning", "warn"),
            ("info", "warn"),
            (" Warning ", "warn"),
            ("ERROR", "error"),
        ],
    )
    def test_default_mapping_applies_to_explicit_and_library_entries(self, generator, severity, expected):
        entries = [self._explicit(severity=severity), self._library(severity=severity)]
        rules = self._generate(generator, self._property_contract(entries))

        assert len(rules) == 2
        assert [rule["criticality"] for rule in rules] == [expected, expected]
        assert [rule["user_metadata"]["severity"] for rule in rules] == [severity.strip()] * 2

    def test_explicit_entry_keeps_severity_in_user_metadata(self, generator):
        rule = self._single_rule(generator, self._property_contract([self._explicit(severity="warning")]))

        assert rule["user_metadata"]["severity"] == "warning"

    def test_implementation_criticality_wins_over_severity(self, generator):
        entry = self._explicit(severity="warning", criticality="error")
        rule = self._single_rule(generator, self._property_contract([entry]))

        assert rule["criticality"] == "error"
        assert rule["user_metadata"]["severity"] == "warning"

    def test_implementation_criticality_skips_unknown_severity(self, generator):
        """The severity is not used when implementation.criticality is set, so it is not checked either."""
        entry = self._explicit(severity="sev-2", criticality="warn")
        rule = self._single_rule(generator, self._property_contract([entry]))

        assert rule["criticality"] == "warn"
        assert rule["user_metadata"]["severity"] == "sev-2"

    def test_entries_without_severity_use_default_criticality(self, generator):
        rules = self._generate(
            generator, self._property_contract([self._explicit(), self._library()]), default_criticality="warn"
        )

        assert [rule["criticality"] for rule in rules] == ["warn", "warn"]
        assert all("severity" not in rule["user_metadata"] for rule in rules)

    def test_custom_mapping_replaces_the_default(self, generator):
        entries = [self._explicit(severity="High"), self._library(severity="low")]
        rules = self._generate(
            generator,
            self._property_contract(entries),
            severity_to_criticality={"high": "error", "LOW": "warn"},
        )

        assert [rule["criticality"] for rule in rules] == ["error", "warn"]

    def test_custom_mapping_can_extend_the_default(self, generator):
        entries = [self._explicit(severity="warning"), self._library(severity="minor")]
        rules = self._generate(
            generator,
            self._property_contract(entries),
            severity_to_criticality={**DEFAULT_SEVERITY_TO_CRITICALITY, "minor": "warn"},
        )

        assert [rule["criticality"] for rule in rules] == ["warn", "warn"]

    def test_custom_mapping_drops_default_keys(self, generator):
        """A custom mapping replaces the default, so 'warning' is no longer known."""
        entry = self._explicit(severity="warning")
        with pytest.raises(ODCSContractError, match="Allowed values: high"):
            self._generate(generator, self._property_contract([entry]), severity_to_criticality={"high": "error"})

    def test_empty_mapping_turns_the_mapping_off(self, generator):
        entries = [self._explicit(severity="warning"), self._library(severity="sev-2")]
        rules = self._generate(generator, self._property_contract(entries), severity_to_criticality={})

        assert [rule["criticality"] for rule in rules] == ["error", "error"]
        assert [rule["user_metadata"]["severity"] for rule in rules] == ["warning", "sev-2"]

    @pytest.mark.parametrize("entry_type", ["explicit", "library"])
    def test_unknown_severity_raises(self, generator, entry_type):
        entry = self._explicit(severity="sev-2") if entry_type == "explicit" else self._library(severity="sev-2")
        with pytest.raises(ODCSContractError, match="severity 'sev-2'.*Allowed values: critical, error, info"):
            self._generate(generator, self._property_contract([entry]))

    def test_unknown_severity_error_names_the_rule(self, generator):
        entry = self._explicit(severity="sev-2", name="amount_not_negative")
        with pytest.raises(ODCSContractError, match="Rule 'amount_not_negative'"):
            self._generate(generator, self._property_contract([entry]))

    @pytest.mark.parametrize(
        "mapping, message",
        [
            ({"warning": "warning"}, "must be 'error' or 'warn'"),
            ({"warning": []}, "must be 'error' or 'warn'"),
            ({"warning": {}}, "must be 'error' or 'warn'"),
            ({"warning": None}, "must be 'error' or 'warn'"),
            ({"": "warn"}, "non-empty strings"),
            ({"High": "error", "high": "warn"}, "maps 'high' to both"),
        ],
    )
    def test_invalid_mapping_raises(self, generator, mapping, message):
        with pytest.raises(ParameterError, match=message):
            self._generate(generator, self._property_contract([self._explicit()]), severity_to_criticality=mapping)

    def test_severity_does_not_affect_predefined_rules(self, generator):
        """Predefined rules come from schema properties, which have no severity."""
        contract = self._property_contract([self._library(severity="warning")])
        contract["schema"][0]["properties"][0]["required"] = True
        rules = self._generate(generator, contract, generate_predefined_rules=True)

        criticality_by_type = {rule["user_metadata"].get("rule_type"): rule["criticality"] for rule in rules}
        assert criticality_by_type["predefined"] == "error"
        assert criticality_by_type["metric"] == "warn"
