"""Main program for gadopt_hpc_helper

Run a G-ADOPT job on an HPC system. Attempts to detect the system on which
we're attempting to run, and construct a batch script and job submission
command for that system. Provides the command-line entry point as the
function main(), a python entrypoint gadopt_hpcrun() which is a synchronous
wrapper to the async entrypoint gadopt_hpcrun_async().

Typical usage example:

  Command line:
    $ gadopt_hpcrun -n 4 python3 gadopt_job.py

  Synchronous:
    rc = gadopt_hpc_helper.gadopt_hpcrun(4, header="#PBS -lstorage=gdata/ab12", ["python3","gadopt_job.py"])

  Asynchronous:
    for paramstr in params:
      procs.append(gadopt_hpc_helper.gadopt_hpcrun_async(4, ["python3","gadopt_job.py",paramstr]))
    rcs = asyncio.gather(procs)
"""

import sys
import os
import asyncio
import argparse
import datetime
import dateutil
import dateutil.parser
from typing import Any

from .logging import logger
from logging import DEBUG

from .systems import get_system
from .config import HPCHelperConfig, default_walltime
from .subcmd import build_sub_cmd
from .script import Gadopt_HPC_Script

system = get_system()
logger.info("Detected system: %s", system.name)


class NothingToDoError(Exception):
    """Raised when no command is provided."""


class NotEnoughMemoryError(Exception):
    """Raised when a user asks for too little memory"""


def gadopt_hpcrun(*args, **kwargs) -> int:
    """
    Runs a blocking version of gadopt_hpcrun_async. See the documentation
    of gadopt_hpcrun_async for more information
    """
    loop = asyncio.get_event_loop()
    rc = loop.run_until_complete(gadopt_hpcrun_async(*args, **kwargs))
    if rc is not None:
        return rc
    raise Exception("Asyncio loop has completed but return status is None")


async def gadopt_hpcrun_async(
    nprocs: int,
    extra_env: str | dict[str, Any] = "",
    queue: str = "",
    ppn: int = -1,
    walltime: datetime.timedelta | None = None,
    outfile: str = "",
    errfile: str = "",
    jobname: str = "",
    template: str = "",
    mem: int = -1,
    prescript: str = "",
    header: str = "",
    debug: bool = False,
    print_script: bool = False,
    save_script: str = "",
    opts_style: str = "cmdline",
    firedrake_module: str = "firedrake",
    cmd: list[str] = [],
) -> int | None:
    """The main entrypoint for running G-ADOPT using a driver script.

    This function takes more configuration options than the command line
    interface, and is intended for more complex changes from the default
    settings. The script template, script header and pre-job script can
    all be modified by this function, but not directly from the command
    line interface. Submits a blocking job to the system's batch queue
    and returns control to the event loop until the job finishes. Returns
    the jobs exit status on completion of the coroutine.

    Args:
      nprocs:
        The total number of processes to be launched by this job
      extra_env (optional):
        Any extra environment required for this job, accepts either
        a single string of comma separated key=value pairs or a dict
      queue (optional):
        The queue on which to submit this job. If not specified, the
        system default queue will be used
      ppn (optional):
        The number of processes to launch per node. If not specified
        the default for the specified queue will be used.
      walltime (optional):
        Walltime as a datetime.timedelta object. If not specified, the
        default (4 hours) will be used
      outfile (optional):
        The name of the stdout file for the job. If not specified, the
        scheduler default will be used
      errfile (optional):
        The name of the stderr file for the job. If not specified, the
        scheduler default will be used
      jobname (optional):
        The name of the job. If not specified, the scheduler default
        will be used
      mem (optional):
        The amount of memory to request with the job. If not specified
        memory will be requested in proportion to the available memory
        on the nodes of the specified queue
      prescript (optional):
        The script to run before the main G-ADOPT job is run. If not
        specified, the system default will be used
      template (optional):
        The job template. If not provided, the default for the system
        will be used
      header (optional):
        The job header. If not provided, the default for the system
        will be used
      debug (optional):
        Enable debugging.
      print_script (optional):
        Do not run the job, instead print a batch script to run the job
      save_script (optional):
        Save the script created (along with the submission command) to the
        provided path
      opts_style (optional):
        Options style to pass to batch system. 'cmdline' places all
        arguments on the submission command line, 'directive' places
        as many arguments as possible in the batch script
      firedrake_module (optional):
        Firedrake module to load in batch job.
      cmd (optional):
        A list containing the command to run. Note that this argument
        isn't really optional as this function will raise an exception
        if cmd is empty

    Returns:
      int: Return status of the batch job

    Raises:
      NothingToDoError: Not given anything command to run

    """
    if debug:
        logger.setLevel(DEBUG)
    if not cmd:
        raise NothingToDoError("No command given to run")
    if not print_script and opts_style == "directive":
        logger.error(
            "Parsing scheduler options into script directives is flakey and not used for running scripts. --opts-style directive can only be use with the --print-script option."
        )
        exit(1)

    logger.info("Will run the following command:\n%s", " ".join(cmd))

    cfg = HPCHelperConfig(
        system,
        nprocs,
        extra_env,
        ppn,
        walltime,
        mem,
        prescript,
        outfile,
        errfile,
        jobname,
        queue,
        template,
        header,
        print_script,
        save_script,
        firedrake_module,
    )
    # First construct the qsub command
    system.scheduler.set_job_size_specific_flags(cfg.nprocs, cfg.ppn, cfg.cores_per_node, cfg.numa_per_node)
    subcmd = build_sub_cmd(system, cfg, opts_style)
    logger.info("Will use the following batch submission command:\n%s", " ".join(subcmd))
    # Set parameters on the executor
    system.scheduler.executor.set_job_size_specific_flags(cfg.nprocs, cfg.ppn, cfg.cores_per_node, cfg.numa_per_node)
    executor = system.scheduler.executor.get()
    if opts_style == "directive":
        cfg.set_directives(system)
        logger.warning("'directive' batch options style is flakey. Double check your script before attempting to run.")
    if save_script or print_script:
        cfg.directives += "\n#Sumbit with:\n#" + " ".join(subcmd) + " <script_name>"
    with Gadopt_HPC_Script(cfg, executor, cmd) as script_file:
        logger.info("Submitting the following script:\n%s", open(script_file).read())
        subcmd.append(script_file)
        logger.debug("%s", subcmd)
        if cfg.print_script:
            print(open(script_file, "r").read())
            return 0
        proc = await asyncio.create_subprocess_exec(*subcmd)
        await proc.wait()
        return proc.returncode

def find_firedrake_module() -> str:
    # Rather than initialise modules in this script, we will query the environment
    # directly
    if 'LOADEDMODULES' in os.environ:
        for mod in os.environ["LOADEDMODULES"].split(":"):
            if mod.startswith("firedrake"):
                return mod
    return "firedrake"


def str_to_gb(string: str) -> int:
    """Convert a string to an integer amount of GB

    This function attempts to convert a string to some number
    of GB to be passed to a batch job request. It tries to be as
    flexible as possible with formatting, though it does not
    accept floating point values. Allowed formats are:

      1073741824 - a plain integer is treated as a number of bytes
      1073741824b
      1G, 1g, 1GB
      1gb        - both 'b' and 'B' are interpreted as bytes
      '1 G', '1 GB' - spaces are ignored

    All SI prefixes from 10^3 to 10^24 are accepted.

    Args:
      string: String to attempt to convert

    Returns:
      int: gigabytes

    Raises:
      NotEnoughMemoryError: The user has requested too little memory (<1GB)
      ValueError: input could not be parsed to any numerical value
    """
    # An integer will be interpreted as bytes
    try:
        mem = int(string) // 1073741824
        if mem == 0:
            raise NotEnoughMemoryError(f"Memory request {string} is under 1GB")
        return mem
    except ValueError:
        pass

    # We accept 1G, 1g, 1GB, 1gb, 1 G, 1 GB...
    s = string.replace(" ", "").upper()
    if s[-1] == "B":
        s = s[:-1]

    # Handle bytes without an SI prefix
    try:
        mem = int(s) // 1073741824
        if mem == 0:
            raise NotEnoughMemoryError(f"Memory request {string} is under 1GB")
        return mem
    except ValueError:
        pass

    si_prefixes = "KMGTPEZY"
    unit = s[-1]
    val = int(s[:-1])
    if unit not in si_prefixes:
        print(unit in si_prefixes)
        raise ValueError(f"Memory request {string} is invalid")
    for u in si_prefixes:
        val *= 1024
        if u == unit:
            break

    mem = val // 1073741824
    if mem == 0:
        raise NotEnoughMemoryError(f"Memory request {string} is under 1GB")
    return mem


def file_to_str(path: str) -> str:
    """Read a file into a string

    If the path is empty, just return an empty string

    Args:
      path: Path to file

    Returns:
      string: Contents of file
    """
    if path == "":
        return ""
    with open(path, "r") as f:
        return f.read()


def str_to_interval(string: str) -> datetime.timedelta:
    """Convert a string into a ``datetime.timedelta`` object.

    Attempts a few different conversions before giving up.
    First tries a straight float conversion and interprets this as
    a number of seconds. Next tries to split the string on colons,
    remove any decimal points and interpret each field as an integer
    in [[DD:]HH:]MM:SS format. If that fails, try passing to
    dateutil.parser and subtracting todays date.

    Args:
      string: String to attempt to interpret as a timedelta

    Returns:
      datetime.timedelta: The time interval deduced from ``string``

    Raises:
      ValueError:
    """
    # integer/float number of seconds
    try:
        return datetime.timedelta(seconds=float(string))
    except ValueError:
        pass

    # DD:MM:HH:SS format
    try:
        return datetime.timedelta(
            **dict(
                zip(
                    ["seconds", "minutes", "hours", "days"], reversed([int(i.split(".")[0]) for i in string.split(":")])
                )
            )
        )
    except ValueError:
        pass

    # Last resort
    try:
        return dateutil.parser.parse(string) - datetime.datetime.now().replace(
            hour=0, minute=0, second=0, microsecond=0
        )
    except dateutil.parser.ParserError:
        # raise a more useful exception
        raise ValueError(f"Do not know how to convert {string} to a time interval")


def main():
    """Command-line entrypoint for gadopt_hpc_helper"""
    parser = argparse.ArgumentParser(prog="gadopt_hpc_helper")
    parser.add_argument("-n", "--np", required=True, type=int, help="Number of CPU cores for job")
    parser.add_argument(
        "-v", "--env", required=False, type=str, default="", help="Additional environment to pass to job"
    )
    parser.add_argument("--ppn", required=False, type=int, default=-1, help="Number of processes per node")
    parser.add_argument("-o", "--outfile", required=False, type=str, default="", help="Path to job stdout")
    parser.add_argument("-e", "--errfile", required=False, type=str, default="", help="Path to job stderr")
    parser.add_argument("-N", "--jobname", required=False, type=str, default="", help="Name of batch job")
    parser.add_argument("-m", "--mem", required=False, type=str_to_gb, default=-1, help="Amount of memory requested")
    parser.add_argument("-q", "--queue", required=False, type=str, default="", help="HPC queue to submit job to")
    parser.add_argument(
        "-t",
        "--walltime",
        required=False,
        type=str_to_interval,
        default=default_walltime,
        help="Job walltime specification in seconds or [[DD:]HH:]MM:SS format",
    )
    parser.add_argument(
        "--template-file",
        required=False,
        type=file_to_str,
        default="",
        help="Path to a file that contains a template to use for this job",
    )
    parser.add_argument("--debug", action="store_true", help="Enable G-ADOPT HPC Helper debugging")
    parser.add_argument(
        "--print-script",
        required=False,
        action="store_true",
        help="Do not run the job, instead print a script that will allow the job to be submitted on this system",
    )
    parser.add_argument("--save-script", required=False, help="Save the created job script to the given path")
    parser.add_argument(
        "--opts-style",
        required=False,
        type=str,
        default="cmdline",
        choices=["cmdline", "directive"],
        help="Options style to pass to batch system. 'cmdline' places all arguments on the submission command line, 'directive' places as many arguments as possible in the batch script. '--opts-style directive' can only be used with --print-script to generate example run scripts for an HPC system",
    )
    parser.add_argument("--firedrake-module", required=False, default=find_firedrake_module(), help="Which firedrake module to load in the batch jobs script.")
    # Undocumented and buggy as per https://bugs.python.org/issue43343#msg387812
    # but the only way to get GNU C-like argument parsing without manually looping
    # through args
    parser.add_argument("rest", nargs=argparse.REMAINDER, help=argparse.SUPPRESS)
    ns = parser.parse_args(sys.argv[1:])

    sys.exit(
        gadopt_hpcrun(
            ns.np,
            ns.env,
            ns.queue,
            ns.ppn,
            ns.walltime,
            ns.outfile,
            ns.errfile,
            ns.jobname,
            ns.template_file,
            ns.mem,
            debug=ns.debug,
            print_script=ns.print_script,
            save_script=ns.save_script,
            opts_style=ns.opts_style,
            firedrake_module=ns.firedrake_module,
            cmd=ns.rest,
        )
    )


if __name__ == "__main__":
    main()
