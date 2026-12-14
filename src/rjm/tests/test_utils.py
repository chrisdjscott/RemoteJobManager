
import os
import logging
import filecmp
import configparser

import pytest

from rjm import utils


def test_backup(tmp_path):
    fn = tmp_path / "file.txt"
    fn.write_text("test contents")

    bn = utils.backup_file(str(fn))

    assert os.path.exists(fn)
    assert os.path.exists(bn)
    assert filecmp.cmp(fn, bn)


@pytest.mark.parametrize("config_vals,expected_vals", [
    ([None, 7, 1, 11, 49], [utils.DEFAULT_RETRY_TRIES, utils.DEFAULT_RETRY_BACKOFF, utils.DEFAULT_RETRY_DELAY, utils.DEFAULT_RETRY_MAX_DELAY]),
    ([False, 7, 1, 11, 49], [utils.DEFAULT_RETRY_TRIES, utils.DEFAULT_RETRY_BACKOFF, utils.DEFAULT_RETRY_DELAY, utils.DEFAULT_RETRY_MAX_DELAY]),
    ([True, 7, 1, 11, 49], [7, 1, 11, 49]),
    ([True, 14, 1106, 131, 200], [14, 1106, 131, 200]),
    ([False, 17, 13, 1189, 3030], [utils.DEFAULT_RETRY_TRIES, utils.DEFAULT_RETRY_BACKOFF, utils.DEFAULT_RETRY_DELAY, utils.DEFAULT_RETRY_MAX_DELAY]),
])
def test_get_retry_values_from_config(config_vals, expected_vals):
    # setup config object
    config = configparser.ConfigParser()
    config["RETRY"] = {
        "tries": str(config_vals[1]),
        "backoff": str(config_vals[2]),
        "delay": str(config_vals[3]),
        "max_delay": str(config_vals[4])
    }
    if config_vals[0] is not None:
        config["RETRY"]["override_defaults"] = "1" if config_vals[0] else "0"

    # run function
    t, b, d, m = utils.get_retry_values_from_config(config)

    # check return values
    assert t == expected_vals[0]
    assert b == expected_vals[1]
    assert d == expected_vals[2]


def test_get_all_globus_scopes():
    config = configparser.ConfigParser()
    config["PROJECT:uoa12345"] = {"remote_endpoint": "qwerty", "remote_path": "asdfg"}
    config["PROJECT:uoa00106"] = {"remote_endpoint": "zxcvb", "remote_path": "other"}
    config["COMPONENTS"] = {"runner": "globus_compute_slurm_runner", "transferer": "globus_https_transferer"}

    scopes = utils.get_all_globus_scopes(config)

    assert utils.TRANSFER_SCOPE in scopes
    assert utils.HTTPS_SCOPE.format(endpoint_id="qwerty") in scopes
    assert utils.HTTPS_SCOPE.format(endpoint_id="zxcvb") in scopes
    # the Globus Compute scopes are included alongside the project scopes
    assert len(scopes) > 3


def test_get_all_globus_scopes_paramiko():
    config = configparser.ConfigParser()
    config["COMPONENTS"] = {"runner": "paramiko_ssh_runner", "transferer": "paramiko_sftp_transferer"}

    assert utils.get_all_globus_scopes(config) == []


@pytest.fixture
def restore_log_levels():
    names = ["rjm", "retry", "pika", "globus", "globus_compute_sdk", "paramiko"]
    levels = {name: logging.getLogger(name).level for name in names}
    yield
    for name, level in levels.items():
        logging.getLogger(name).setLevel(level)


def test_setup_logging_quietens_pika(tmp_path, mocker, restore_log_levels):
    mocker.patch("rjm.config.CONFIG_FILE_LOCATION", str(tmp_path / "missing.ini"))

    utils.setup_logging(log_file=str(tmp_path / "rjm.log"))

    assert logging.getLogger("pika").level == logging.CRITICAL


def test_setup_logging_logextra_sets_pika_level(tmp_path, mocker, restore_log_levels):
    mocker.patch("rjm.config.CONFIG_FILE_LOCATION", str(tmp_path / "missing.ini"))

    utils.setup_logging(log_file=str(tmp_path / "rjm.log"), log_level="debug", cli_extra=True)

    assert logging.getLogger("pika").level == logging.DEBUG


def test_setup_logging_config_overrides_pika_level(tmp_path, mocker, restore_log_levels):
    config_file = tmp_path / "rjm_config.ini"
    config_file.write_text("[LOGGING]\npika = WARNING\n")
    mocker.patch("rjm.config.CONFIG_FILE_LOCATION", str(config_file))
    config = configparser.ConfigParser()
    config.read(config_file)
    mocker.patch("rjm.config.load_config", return_value=config)

    utils.setup_logging(log_file=str(tmp_path / "rjm.log"))

    assert logging.getLogger("pika").level == logging.WARNING
