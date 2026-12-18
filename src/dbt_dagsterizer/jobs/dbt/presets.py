def models_job(
    *,
    name: str,
    models: list[str],
    model_relations: dict[str, list[str]] | None = None,
    model_variants: dict[str, list[list[str]]] | None = None,
    key_prefix: str = "dbt",
    include_upstream: bool = False,
    partitions: str | None = None,
):
    if not name:
        raise ValueError("Job name must be non-empty")
    if not models:
        raise ValueError("Models list must be non-empty")

    if model_variants is not None:
        keys = [key for model in models for key in model_variants[model]]
    elif model_relations:
        keys = [model_relations[model] for model in models if model in model_relations]
    else:
        keys = [[key_prefix, model] for model in models]
    return {
        "name": name,
        "selection": {
            "type": "asset_keys",
            "keys": keys,
            "upstream": include_upstream,
        },
        "partitions": partitions,
    }


def dbt_cli_build_job(
    *,
    name: str,
    models: list[str],
    vars: dict | None = None,
    include_upstream: bool = False,
    partitions: str = "daily",
):
    if not name:
        raise ValueError("Job name must be non-empty")
    if not models:
        raise ValueError("Models list must be non-empty")

    prefix = "+" if include_upstream else ""
    select_str = " ".join([f"{prefix}{model}" for model in models])

    return {
        "type": "dbt_cli",
        "name": name,
        "command": "build",
        "select": select_str,
        "vars": vars or {},
        "partitions": partitions,
    }

