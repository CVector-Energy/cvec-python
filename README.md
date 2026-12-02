# CVec Client Library

The "cvec" package is the Python SDK for CVector Energy.

# Getting Started

## Installation

Assuming that you have a supported version of Python installed, you can first create a venv with:

```
python -m venv .venv
```

Then, activate the venv:

```
. .venv/bin/activate
```

Then, you can install cvec from PyPI with:

```
pip install cvec
```

## Using cvec

Import the cvec package.

```
import cvec
```

Construct the CVec client. The host and api_key can be given through parameters to the constructor or from the environment variables CVEC_HOST and CVEC_API_KEY:

```
cvec = cvec.CVec()
```

### MetricDataPoint

`cvec.models.MetricDataPoint` is a plain data type for one time-series value, with a `name`, a `time`, and either a `value_double` (for numeric values) or a `value_string` (for string values). The `CVec` client no longer reads or writes metric data.

# CVec Class

The SDK provides an API client class named `CVec` with the following functions.

## `__init__(?host, ?api_key, ?timeout)`

Setup the SDK with the given host and API Key. The host and API key are loaded from environment variables CVEC_HOST and CVEC_API_KEY if they are not given as arguments to the constructor. The tenant ID is automatically fetched from the host's `/config` endpoint. The `timeout` is the HTTP request timeout in seconds (default 30, `None` disables it).
