"""
CLI command to retrieve annotations and labels from meta-hq.

Author: Parker Hicks
Date: 2025-09-05

Last updated: 2026-04-01 by Parker Hicks
"""

from datetime import datetime
from pathlib import Path

import click
from metahq_core.util.progress import get_console
from metahq_core.util.supported import get_database_version, get_log_dir, supported

from metahq_cli.logger import setup_logger
from metahq_cli.retrieval_builder import Builder
from metahq_cli.retriever import Retriever
from metahq_cli.util.checkers import check_if_txt, resolve_outdir
from metahq_cli.util.common_args import (
    logging_args,
    ontology_retrieval_args,
    retrieval_args,
)
from metahq_cli.util.helpers import set_verbosity

AGE_GROUPS = supported("age_groups")
NOW = datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def validate_age_terms(ctx, param, value: str) -> str:
    """Click callback for `retrieve age --terms`.

    Accepts `all`, a single age group, a comma-separated list of age groups
    (e.g. `fetus,adult`), or a path to a text file of age groups. A plain
    `click.Choice` only accepts one value, which rejected the documented
    comma-separated form.

    For a text file, every non-blank line is checked against the supported
    age groups and the path is returned unchanged for downstream loading.
    """
    if value == "all":
        return value

    if Path(value).is_file():
        terms = [term for term in check_if_txt(value) if term]
        if not terms:
            raise click.BadParameter(f"{value} contains no age groups.")
        _raise_unsupported_age_terms([t for t in terms if t not in AGE_GROUPS])
        return value

    _raise_unsupported_age_terms(
        [term for term in value.split(",") if term.strip() not in AGE_GROUPS]
    )
    return ",".join(term.strip() for term in value.split(","))


def _raise_unsupported_age_terms(bad: list[str]) -> None:
    """Raise a click.BadParameter listing unsupported age groups, if any."""
    if bad:
        raise click.BadParameter(
            f"{', '.join(bad)} not in supported age groups: "
            f"{', '.join(AGE_GROUPS + ['all'])}."
        )


def check_direct(mode: str, direct: bool, verbose: bool, logger) -> str:
    """Checks if direct flag was passed to return direct annotations.

    Parameters
    ----------
    mode: str
        The user's passed mode. Either annotate or label.

    direct: bool
        Value of the `direct` command argument.

    verbose: bool
        Verbosity yes or no.

    logger: logging.Logger
        Initialized Python Logger object.

    Returns
    -------
    'direct' if `direct` is True, otherwise mode.

    """
    if direct:
        if verbose:
            logger.info("Overriding passed mode '%s' with 'direct'.", mode)
        return "direct"
    return mode


# ===================================================
# ==== entry point
# ===================================================
@click.group
def retrieve_commands():
    """Retrieval commands for tissue, disease, sex, and age annotations."""


@retrieve_commands.command("age")
@click.option(
    "--terms",
    type=str,
    callback=validate_age_terms,
    default="all",
    help="Age groups to choose. Can combine like 'fetus,adult'.",
)
@retrieval_args
@logging_args
def retrieve_age(
    terms,
    level,
    fmt,
    metadata,
    filters,
    license,
    output,
    log_level,
    quiet,
    refinebio,
):
    """Retrieval command for age group annotations."""
    if metadata == "default":
        metadata = level

    verbose = set_verbosity(quiet)
    log = setup_logger(
        __name__, console=get_console(), level=log_level, log_dir=get_log_dir()
    )

    builder = Builder(logger=log, verbose=verbose)

    # parse and check filters
    filters = builder.get_filters(filters)

    # resolve output directory (creates it, incrementing suffix if it exists)
    resolved_dir = resolve_outdir(output)

    # make configs
    attribute = "age"
    query_config = builder.query_config("geo", attribute, level, filters, license)
    curation_config = builder.curation_config(terms, "direct", attribute)
    output_config = builder.output_config(
        resolved_dir, fmt, metadata, level=level, attribute=attribute
    )
    citation_config = builder.citation_config(
        version=get_database_version(),
        attribute=attribute,
        terms=terms,
        level=level,
        filters=filters,
        mode="annotate",  # show annotate instead of direct for interpretability
        license=license,
        date=NOW,
        outdir=resolved_dir,
    )

    # retrieve
    retriever = Retriever(
        query_config=query_config,
        curation_config=curation_config,
        output_config=output_config,
        citation_config=citation_config,
        logger=log,
        verbose=verbose,
        refinebio=refinebio,
    )
    retriever.retrieve()


@retrieve_commands.command("diseases")
@click.option("--terms", type=str, default="MONDO:0004994,MONDO:0018177")
@retrieval_args
@ontology_retrieval_args
@logging_args
def retrieve_diseases(
    terms,
    level,
    mode,
    fmt,
    metadata,
    filters,
    license,
    output,
    log_level,
    quiet,
    direct,
    refinebio,
):
    """Retrieval command for disease ontology terms."""
    if metadata == "default":
        metadata = level

    verbose = set_verbosity(quiet)
    log = setup_logger(
        __name__, console=get_console(), level=log_level, log_dir=get_log_dir()
    )

    # hidden from user. Used to test annotation quality.
    mode = check_direct(mode, direct, verbose, log)
    builder = Builder(logger=log, verbose=verbose)

    # parse and check filters
    filters = builder.get_filters(filters)

    # resolve output directory (creates it, incrementing suffix if it exists)
    resolved_dir = resolve_outdir(output)

    # make configs
    attribute = "disease"
    query_config = builder.query_config("geo", attribute, level, filters, license)
    curation_config = builder.curation_config(terms, mode, "mondo")
    output_config = builder.output_config(
        resolved_dir, fmt, metadata, level=level, attribute=attribute
    )
    citation_config = builder.citation_config(
        version=get_database_version(),
        attribute=attribute,
        terms=terms,
        level=level,
        filters=filters,
        mode=mode,
        license=license,
        date=NOW,
        outdir=resolved_dir,
    )

    # retrieve
    retriever = Retriever(
        query_config=query_config,
        curation_config=curation_config,
        output_config=output_config,
        citation_config=citation_config,
        logger=log,
        verbose=verbose,
        refinebio=refinebio,
    )
    retriever.retrieve()


@retrieve_commands.command("sex")
@click.option("--terms", type=str, default="male,female")
@retrieval_args
@logging_args
def retrieve_sex(
    terms,
    level,
    fmt,
    metadata,
    filters,
    license,
    output,
    log_level,
    quiet,
    refinebio,
):
    """Retrieval command for sex annotations."""
    if metadata == "default":
        metadata = level

    verbose = set_verbosity(quiet)
    log = setup_logger(
        __name__, console=get_console(), level=log_level, log_dir=get_log_dir()
    )

    builder = Builder(logger=log, verbose=verbose)

    # parse and check filters
    filters = builder.get_filters(filters)

    # resolve output directory (creates it, incrementing suffix if it exists)
    resolved_dir = resolve_outdir(output)

    # make configs
    attribute = "sex"
    query_config = builder.query_config("geo", attribute, level, filters, license)
    curation_config = builder.curation_config(terms, "direct", attribute)
    output_config = builder.output_config(
        resolved_dir, fmt, metadata, level=level, attribute=attribute
    )
    citation_config = builder.citation_config(
        version=get_database_version(),
        attribute=attribute,
        terms=terms,
        level=level,
        filters=filters,
        mode="annotate",  # show annotate instead of direct for interpretability
        license=license,
        date=NOW,
        outdir=resolved_dir,
    )

    # retrieve
    retriever = Retriever(
        query_config=query_config,
        curation_config=curation_config,
        output_config=output_config,
        citation_config=citation_config,
        logger=log,
        verbose=verbose,
        refinebio=refinebio,
    )
    retriever.retrieve()


@retrieve_commands.command("tissues")
@click.option("--terms", type=str, default="UBERON:0000948,UBERON:0000955")
@retrieval_args
@ontology_retrieval_args
@logging_args
def retrieve_tissues(
    terms,
    level,
    mode,
    fmt,
    metadata,
    filters,
    license,
    output,
    log_level,
    quiet,
    direct,
    refinebio,
):
    """Retrieval command for tissue ontology terms."""
    if metadata == "default":
        metadata = level

    verbose = set_verbosity(quiet)
    log = setup_logger(
        __name__, console=get_console(), level=log_level, log_dir=get_log_dir()
    )

    # hidden from user. Used to test annotation quality.
    mode = check_direct(mode, direct, verbose, log)
    builder = Builder(logger=log, verbose=verbose)

    # parse and check filters
    filters = builder.get_filters(filters)

    # resolve output directory (creates it, incrementing suffix if it exists)
    resolved_dir = resolve_outdir(output)

    # make configs
    attribute = "tissue"
    query_config = builder.query_config("geo", attribute, level, filters, license)
    curation_config = builder.curation_config(terms, mode, "uberon")
    output_config = builder.output_config(
        resolved_dir, fmt, metadata, level=level, attribute=attribute
    )
    citation_config = builder.citation_config(
        version=get_database_version(),
        attribute=attribute,
        terms=terms,
        level=level,
        filters=filters,
        mode=mode,
        license=license,
        date=NOW,
        outdir=resolved_dir,
    )

    # retrieve
    retriever = Retriever(
        query_config=query_config,
        curation_config=curation_config,
        output_config=output_config,
        citation_config=citation_config,
        logger=log,
        verbose=verbose,
        refinebio=refinebio,
    )
    retriever.retrieve()
