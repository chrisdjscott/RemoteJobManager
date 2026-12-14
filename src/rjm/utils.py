
import os
import math
import logging
import shutil
from datetime import datetime

from fair_research_login import NativeClient, JSONTokenStorage

from rjm import config as config_helper


# default file locations
TOKEN_FILE_LOCATION = os.path.join(
    os.path.expanduser("~"),
    ".rjm",
    "rjm_tokens.json"
)

# Globus client id for this app
CLIENT_ID = "b7f9ff16-4094-4d2a-8183-6dfd9362096a"

# some Globus auth scopes
SEARCH_SCOPE = "urn:globus:auth:scope:search.api.globus.org:all"
OPENID_SCOPE = "openid"
TRANSFER_SCOPE = "urn:globus:auth:scope:transfer.api.globus.org:all"
HTTPS_SCOPE = "https://auth.globus.org/scopes/{endpoint_id}/https"

# default logging levels
LOG_LEVEL_RJM = logging.INFO
LOG_LEVEL_RETRY = logging.WARNING
LOG_LEVEL_OTHER = logging.ERROR
# pika (used by Globus Compute to receive results) logs dropped connections at
# ERROR even though the SDK reconnects; real failures surface via the futures
LOG_LEVEL_PIKA = logging.CRITICAL

# defaults for retries
DEFAULT_RETRY_TRIES = -1  # number of times to retry (-1 means no limit)
DEFAULT_RETRY_BACKOFF = 2  # factor to increase delay by each time
DEFAULT_RETRY_DELAY = 5  # initial delay
DEFAULT_RETRY_MAX_DELAY = 900

logger = logging.getLogger(__name__)
logging.captureWarnings(True)


def setup_logging(log_name=None, log_file=None, log_level=None, cli_extra=False):
    # name
    if log_name is None:
        log_name = "%(name)s"

    # set the default levels
    logging.basicConfig(
        level=LOG_LEVEL_OTHER,
        filename=log_file,
        format=f'%(asctime)s|{log_name}|%(levelname)s|%(message)s',
    )
    logging.getLogger("rjm").setLevel(LOG_LEVEL_RJM)
    # we also want retries to be logged, which are done at level WARNING
    logging.getLogger("retry").setLevel(LOG_LEVEL_RETRY)
    logging.getLogger("pika").setLevel(LOG_LEVEL_PIKA)

    # check if specific levels are set in log file
    if os.path.exists(config_helper.CONFIG_FILE_LOCATION):
        try:
            config = config_helper.load_config()
        except config_helper.RemoteJobConfigError:
            pass
        else:
            if "LOGGING" in config:
                for logger_name, level_name in config.items("LOGGING"):
                    level = getattr(logging, level_name, None)
                    if level is not None:
                        logging.getLogger(logger_name).setLevel(level)

    # command line overrides rjm log level
    if log_level is not None:
        if log_level == "warn":  # "warn" is deprecated
            log_level = "warning"
        level = getattr(logging, log_level.upper(), None)
        if level is not None:
            logging.getLogger("rjm").setLevel(level)
            if cli_extra:
                # same level for globus and paramiko
                logging.getLogger("globus").setLevel(level)
                logging.getLogger("globus_compute_sdk").setLevel(level)
                logging.getLogger("paramiko").setLevel(level)
                logging.getLogger("pika").setLevel(level)


def handle_globus_auth(scopes, token_file=TOKEN_FILE_LOCATION,
                       client_id=CLIENT_ID, name="RemoteJobManager",
                       query_params=None):
    """Load the globus auth that should have already been configured"""
    # TODO: make open browser tab optional

    cli = NativeClient(
        client_id=client_id,
        token_storage=JSONTokenStorage(token_file),  # save/load tokens here
        app_name=name,
    )

    if query_params is not None:
        logger.debug(f"Query params for globus auth login: {query_params}")

    # get the requested scopes (load tokens from file if available, otherwise request new tokens)
    cli.login(refresh_tokens=True, requested_scopes=scopes, query_params=query_params)

    return cli


def get_all_globus_scopes(config):
    """
    Return the Globus scopes needed to run jobs under every configured project

    Includes the transfer scope, the HTTPS scope of each project's guest
    collection and the Globus Compute scopes. Returns an empty list for the
    paramiko stack, which does not use Globus.

    """
    if config_helper.is_paramiko_stack(config):
        return []

    # imported here to avoid a circular import: the runner base imports utils
    from rjm.runners.globus_compute_slurm_runner import CustomLoginManager

    scopes = [TRANSFER_SCOPE]
    for project in config_helper.get_projects(config):
        section = f"{config_helper.PROJECT_SECTION_PREFIX}{project}"
        endpoint = config.get(section, "remote_endpoint")
        scopes.append(HTTPS_SCOPE.format(endpoint_id=endpoint))

    scopes.extend(CustomLoginManager().get_scopes())

    return scopes


def pretty_size_from_bytes(size_bytes):
    """Scale size in bytes"""
    if size_bytes == 0:
        return 0, "B"
    size_name = ("B", "KiB", "MiB", "GiB", "TiB", "PiB", "EiB", "ZiB", "YiB")
    i = int(math.floor(math.log(size_bytes, 1024)))
    p = math.pow(1024, i)
    s = round(size_bytes / p, 2)
    return s, size_name[i]


def backup_file(file_path):
    """Backup the given file"""
    if os.path.exists(file_path):
        now = datetime.now().strftime("%Y%m%dT%H%M%S")
        bkp_file = file_path + f'-{now}'
        bkp_file_base = bkp_file
        count = 1
        while os.path.exists(bkp_file):
            bkp_file = f"{bkp_file_base}-{count}"
            count += 1
        shutil.copy(file_path, bkp_file)

        return bkp_file


def get_retry_values_from_config(config):
    """
    Return retry values (tries, backoff and delay)

    """
    use_config_vals = config.getboolean("RETRY", "override_defaults", fallback=False)

    if use_config_vals:
        retry_tries = config.getint("RETRY", "tries", fallback=DEFAULT_RETRY_TRIES)
        retry_backoff = config.getint("RETRY", "backoff", fallback=DEFAULT_RETRY_BACKOFF)
        retry_delay = config.getint("RETRY", "delay", fallback=DEFAULT_RETRY_DELAY)
        retry_max_delay = config.getint("RETRY", "max_delay", fallback=DEFAULT_RETRY_MAX_DELAY)
        logger.debug(f"Using retry values from config: tries={retry_tries}, backoff={retry_backoff}, delay={retry_delay}, max_delay={retry_max_delay}")
    else:
        retry_tries = DEFAULT_RETRY_TRIES
        retry_backoff = DEFAULT_RETRY_BACKOFF
        retry_delay = DEFAULT_RETRY_DELAY
        retry_max_delay = DEFAULT_RETRY_MAX_DELAY
        logger.debug(f"Using default retry values: tries={retry_tries}, backoff={retry_backoff}, delay={retry_delay}, max_delay={retry_max_delay}")

    return retry_tries, retry_backoff, retry_delay, retry_max_delay
