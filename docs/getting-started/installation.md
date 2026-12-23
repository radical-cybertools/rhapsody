# Installation

RHAPSODY can be installed from source or via pip. We recommend using a virtual environment.

## Prerequisites

- **Python**: 3.11 or higher.
- **asyncio**: Included in the Python standard library.

## Standard Installation

To install the core RHAPSODY package:

```bash
pip install rhapsody-py
```

## Complete Installation (Recommended)

To install RHAPSODY with all optional backends and dependencies (Dragon, Dask, Orbit, etc.):

```bash
pip install "rhapsody-py[all]"
```

!!! warning "Backend Dependencies"
    Some backends require specific system-level libraries or environments. For example, the Dragon backend requires the Dragon runtime to be installed and configured on your HPC system.

## Optional Extras

You can also install specific backend supports individually:

- **Dask**: `pip install "rhapsody-py[dask]"`
- **Dragon**: `pip install "rhapsody-py[dragon]"`
- **Orbit**: `pip install "rhapsody-py[orbit]"` (requires Python >= 3.10)
- **Dragon AI (vLLM) Inference**: `pip install "rhapsody-py[ai]"`
- **Agent backend tests** (experimental): `pip install "rhapsody-py[testing]"` installs pytest and pytest-asyncio for `rhapsody.testing`, the suite an agent engine built in another package runs. See [Agent backends](../execution/agent-backends.md).
- **Data Backends (Redis / Dragon)**: no extra install for `RedisDataBackend` (just a `redis-server` binary on `PATH`); `DragonDataBackend` uses the `[dragon]` extra above. See [Data Backends](../data-backends/index.md).

!!! note "Pre-release 0.9.0rc1"
    The Dragon agent backends come in the pre-release 0.9.0rc1, which needs DragonHPC 0.15.1rc1
    (Python 3.12, Linux x86_64). pip installs a pre-release only when asked by version:
    `pip install "rhapsody-py[dragon]==0.9.0rc1"`.

## Verification

After installation, you can verify that RHAPSODY is working correctly by running:

```bash
python3 -c "import rhapsody; print(rhapsody.__version__)"
```
