import os
import pwd
from pathlib import Path
import shlex
import shutil
import subprocess
from payu.branch import clone, list_branches
from payu.fsops import read_config
from payu.metadata import Metadata
from .base_experiment import BaseExperiment
from .pbs_job_manager import PBSJobManager, run_payu
import git


class ExperimentRunner(BaseExperiment):
    """
    Handles setup, cloning, and running control & perturbation experiments.
    """

    def __init__(self, indata: dict):
        super().__init__(indata)

        self.pbsjobmanager = PBSJobManager()
        override = os.environ.get("PAYU_LAB_PATH", self.lab_path)
        self.lab_path = (self.base_directory / override).resolve() if override else None

    def run(self) -> None:
        """
        Main function to set up and run experiments.
        """
        self._print_branches_available()
        all_cloned_directories = self._create_cloned_directory()

        labs = {path: self._laboratory(path, sweep=(path / "work").is_dir()) for path in all_cloned_directories}
        for indx, (expt, branch, nrun) in enumerate(zip(all_cloned_directories, self.running_branches, self.nruns)):
            self._generate_restart_symlinks_for_branch(expt, branch, indx)
            self.pbsjobmanager.pbs_job_runs(expt, nrun, lab_path=labs[expt])

    @staticmethod
    def _check_sweep_path(path: Path) -> None:
        # Payu 1.4 splits its removal command internally, even with an argv-based caller.
        try:
            if shlex.split(str(path)) == [str(path)]:
                return
        except ValueError:
            pass
        raise RuntimeError(f"Payu cannot safely sweep {path}. Use a path without spaces, quotes or escapes.")

    def _linked_laboratory(self, directory: Path) -> Path | None:
        """Use the generator's laboratory when no runner override was supplied."""
        lab = self.lab_path
        for kind in ("archive", "work"):
            link = directory / kind
            if not link.is_symlink():
                continue
            # Read the original layout before resolving any aliases beneath it.
            target = link.parent / link.readlink()
            if target.parent.name != kind:
                raise RuntimeError(f"Cannot identify the payu laboratory from {link} -> {target}.")
            linked_lab = target.parent.parent.resolve()
            if lab is not None and lab != linked_lab:
                raise RuntimeError(f"Payu laboratory {lab} conflicts with {link} -> {target}. Check lab_path.")
            lab = linked_lab
        return lab

    def _clone_laboratory(self, branch: str) -> Path | None:
        # The control branch is a clone even in an otherwise worktree-based plan.
        head = self.base_directory / ".git" / "HEAD"
        if head.is_file() and head.read_text().strip() == f"ref: refs/heads/{branch}":
            return self._linked_laboratory(self.base_directory)
        return self.lab_path

    def _laboratory(self, directory: Path, *, sweep: bool = False) -> Path | None:
        head = self._base_worktree_head(directory)
        lab = self._linked_laboratory(directory) if head else self._clone_laboratory(directory.parent.name)
        if sweep and lab is not None:
            self._check_sweep_path(lab)
        config_path = directory / "config.yaml"
        if not config_path.is_file() or (head is None and not sweep):
            return lab
        config = read_config(config_path)
        if sweep and lab is None:
            lab = self._configured_laboratory(directory, config)
            if lab is not None:
                self._check_sweep_path(lab)
        if Path(config["control_path"]) != directory.resolve():
            raise RuntimeError(f"Unexpected control directory in {config_path}. Remove the control override.")
        if lab is not None:
            branch = head.removeprefix("ref: refs/heads/") if head else directory.parent.name
            metadata = Metadata(lab / "archive", config_path=config_path, control_path=directory, branch=branch)
            if metadata.enabled and not metadata.uuid and not config.get("experiment"):
                raise RuntimeError(f"Missing experiment UUID in {directory}. Rerun the generator.")
            metadata.set_experiment_name()
            for kind in ("archive", "work"):
                link = directory / kind
                expected = lab / kind / metadata.experiment_name
                if (lab / kind).resolve() not in expected.resolve().parents or expected.is_symlink():
                    raise RuntimeError(f"Unsafe payu {kind} destination: {expected}")
                if kind == "archive" and metadata.enabled and expected.exists():
                    if not metadata.has_archive(metadata.experiment_name):
                        raise RuntimeError(f"The archive UUID does not match {directory}. Refusing to use {expected}.")
                if link.is_symlink() and link.resolve() != expected.resolve():
                    raise RuntimeError(f"Unexpected {kind} link in {directory}. Expected {expected}.")
                if sweep:
                    self._check_sweep_path(expected)
        return lab

    @staticmethod
    def _configured_laboratory(directory: Path, config: dict) -> Path | None:
        """Follow payu's default selection without initialising the laboratory during preflight."""
        name = config.get("laboratory", config.get("model"))
        if not name:
            return None
        if Path(name).is_absolute():
            return Path(name)
        base = next(path for path in (Path("/short"), Path("/scratch"), Path(".")) if path.exists())
        project = config.get("project", os.environ.get("PROJECT", ""))
        shortpath = Path(config.get("shortpath", base / project))
        user = config.get("user", pwd.getpwuid(os.getuid()).pw_name)
        return (directory / shortpath / user / name).resolve()

    def _print_branches_available(self):
        list_branches(config_path=self.base_directory / "config.yaml")

    def _create_cloned_directory(self) -> None:
        """
        Clones the experiment repository if it doesn't already exist.
        """
        if not self.running_branches:
            raise ValueError("No running branches provided!")

        all_cloned_directories = [Path(self.test_path) / b / self.repository_directory for b in self.running_branches]

        for clone_dir, branch in zip(all_cloned_directories, self.running_branches):
            if self._check_worktree(clone_dir, branch):
                print(f"-- Test dir: {clone_dir} is a worktree of {self.base_directory}, using it as it is.")
            elif clone_dir.exists():
                print(f"-- Test dir: {clone_dir} already exists, skipping cloning.")
                if not self._update_existing_repo(clone_dir, branch):
                    print(f"Failed to update existing repo {clone_dir}, leaving as it is.")
            else:
                print(f"-- Cloning branch '{branch}' into {clone_dir}...")
                self._do_clone(clone_dir, branch)

        return all_cloned_directories

    def _check_worktree(self, directory: Path, branch: str) -> bool:
        """Require the expected branch and base repository before using a linked checkout."""
        if directory.is_symlink() or directory.parent.is_symlink():
            raise RuntimeError(f"Refusing to use an experiment directory through a symlink: {directory}")
        head = self._base_worktree_head(directory)
        if head is None:
            if (directory / ".git").is_file():
                raise RuntimeError(f"{directory} is not a worktree of {self.base_directory}.")
            return False
        if head != f"ref: refs/heads/{branch}":
            raise RuntimeError(f"{directory} has HEAD '{head}' instead of branch '{branch}'.")
        if git.cmd.Git(directory).status("--porcelain", "--untracked-files=no"):
            raise RuntimeError(f"Commit or stash uncommitted changes in {directory} before running or sweeping it.")
        return True

    @staticmethod
    def _check_removable(directory: Path) -> None:
        """Detect files that would make Git refuse removal after a successful hard sweep."""
        files = git.cmd.Git(directory).ls_files("--others", "--exclude-standard", "-z")
        for name in files.split("\0"):
            if not name or (name in {"work", "archive"} and (directory / name).is_symlink()):
                continue
            raise RuntimeError(f"Move or commit untracked file {directory / name} before hard deletion.")

    def _base_worktree_head(self, directory: Path) -> str | None:
        """
        If `directory` is a git worktree of the base repository, return its HEAD (for example
        `ref: refs/heads/perturb_1`), otherwise None.

        A worktree has a `.git` file pointing to `<base>/.git/worktrees/<name>`, where git keeps its HEAD.
        """
        dotgit = directory / ".git"
        if not dotgit.is_file():
            return None

        gitdir_line = dotgit.read_text().strip()
        if not gitdir_line.startswith("gitdir:"):
            return None
        gitdir = (directory / gitdir_line.removeprefix("gitdir:").strip()).resolve()

        if gitdir.parent.name != "worktrees" or gitdir.parent.parent != (self.base_directory / ".git").resolve():
            return None
        return (gitdir / "HEAD").read_text().strip()

    def _do_clone(self, clone_dir: Path, branch: str):
        # Payu gives the environment precedence over the explicit clone argument.
        previous = os.environ.get("PAYU_LAB_PATH")
        try:
            if previous:
                os.environ["PAYU_LAB_PATH"] = str(self.lab_path)
            clone(
                repository=str(self.base_directory),
                directory=clone_dir,
                branch=branch,
                keep_uuid=self.keep_uuid,
                model_type=self.model_type,
                config_path=self.config_path,
                lab_path=self._clone_laboratory(branch),
                new_branch_name=self.new_branch_name,
                restart_path=self.restart_path,
                parent_experiment=self.parent_experiment,
                start_point=self.start_point,
            )
        finally:
            if previous:
                os.environ["PAYU_LAB_PATH"] = previous

    def _update_existing_repo(self, clone_dir: Path, target_ref: str) -> bool:
        """
        Updates the repo without removing the dir or untracked files
        target_ref: branch to checkout
        """
        rel_path = clone_dir.relative_to(self.test_path)

        try:
            repo = git.Repo(str(clone_dir))
            remote = repo.remotes.origin
            remote.fetch(prune=True)

            # save current HEAD
            current_commit = repo.head.commit.hexsha

            # ensure branch exists
            if target_ref in repo.heads:
                repo.git.checkout(target_ref)
            else:
                repo.git.checkout("-b", target_ref, f"origin/{target_ref}")

            # try pulling with rebase
            try:
                repo.git.pull("--rebase", "--autostash", "origin", target_ref)
            except git.exc.GitCommandError:
                repo.git.reset("--keep", f"origin/{target_ref}")

            # save new HEAD after update
            new_commit = repo.head.commit.hexsha

            if current_commit == new_commit:
                print(f"-- Repo {rel_path} is already up to date with {target_ref}.")
            else:
                print(
                    f"-- Repo {rel_path} updated from {current_commit[:7]} to {new_commit[:7]} on branch {target_ref}."
                )
                changed = repo.git.diff("--name-only", current_commit, new_commit).splitlines()
                if changed:
                    print("-- Changed files:")
                    for file in changed:
                        print(f"   -- {file}")

            return True
        except git.exc.GitCommandError as e:
            print(f"Failed updating existing repo {rel_path}: {e}")
            return False

    def _generate_restart_symlinks_for_branch(self, expt_path: Path, branch: str, indx: int) -> None:
        """
        Create symlink:
        <branch>/<repo>/archive/<restart_tag>  ->  <src_branch>/<repo>/archive/<restart_tag>
        when mode == 'restart'. For 'cold' do nothing.
        """
        restart_mode, src_branch, restart_tag = self._resolve_restart_tag(branch, indx)

        if restart_mode == "cold":
            print(f"-- {branch} Starting from cold start.")
            return

        # restart dir
        source_restart_path = (
            Path(self.test_path) / src_branch / self.repository_directory / "archive" / restart_tag
        ).resolve()

        # check if source restart path exists and contains restart files
        if not source_restart_path.exists() or not source_restart_path.is_dir():
            raise FileNotFoundError(f"-- Source restart path does not exist: {source_restart_path}")

        if not any(source_restart_path.iterdir()):
            raise FileNotFoundError(f"-- Source restart path is empty in {source_restart_path}")

        # restart dir symlink for this branch
        dest_restart_path = expt_path / "archive" / restart_tag

        needs_update = not dest_restart_path.is_symlink() or (
            dest_restart_path.is_symlink() and not dest_restart_path.exists()
        )

        if needs_update:
            if dest_restart_path.exists() or dest_restart_path.is_symlink():
                dest_restart_path.unlink()
                print(f"-- Removed old restart symlink: {dest_restart_path}")
            dest_restart_path.symlink_to(source_restart_path)
            print(f"-- Created restart symlink: {dest_restart_path} -> {source_restart_path}")

        else:
            print(f"-- Restart symlink already exists and is valid: {dest_restart_path}")

        return source_restart_path

    def _resolve_restart_tag(self, branch: str, indx: int) -> str:
        """
        Return the restart tag to a per-branch (restart_mode, src_branch, restart_tag).
        """
        s = self.startfrom_restart
        if isinstance(s, list):
            if len(s) != len(self.running_branches):
                raise ValueError("startfrom_restart list length must match running_branches.")
            return self._parse_restart_entry(s[indx])
        else:
            raise TypeError("startfrom_restart must be list[str, str, str]!")

    def _parse_restart_entry(self, entry: str) -> tuple[str, str, str]:
        """
        Returns a tuple (restart_mode, src_branch, restart_tag)
        restart_mode: 'cold' | 'restart'
        src_branch: branch name providing the restart files
        restart_tag: restartxxx, suchas restart000
        """
        if entry == "cold":
            return ("cold", None, None)

        src_branch, restart_tag = entry.split("/", 1)
        return ("restart", src_branch, restart_tag)

    def delete_experiments(
        self,
        branches: list[str] = None,
        all_branches: bool = False,
        hard: bool = False,
        dry_run: bool = False,
        remove_repo_dir: bool = False,
    ) -> None:
        """
        Deletes generated experiments using `payu sweep --hard` or
        cleans run artefacts while keeping the experiment directory intact using `payu sweep`.

        Parameters:
            branches (list[str] | None): List of branches to delete.
            all_branches (bool | False): If True, deletes all known branches.
            hard (bool | False): If True, performs a hard delete removing all files. Defaults to False.
            dry_run (bool | False): If True, only simulates the delete without deleting files. Defaults to False.
            remove_repo_dir (bool | False): If True, removes the base repository directory if no branches are using it.
        """
        if all_branches and branches is not None:
            raise ValueError("Pass either branches=[...] or all_branches=True")

        if not all_branches and not branches:
            raise ValueError("No branches specified for delete! Pass either branches=[...] or all_branches=True")

        target_branches = list(self.running_branches or []) if all_branches else list(branches or [])
        if not target_branches:
            raise ValueError("No branches specified for delete and no running_branches available.")
        experiment_paths = [Path(self.test_path) / branch / self.repository_directory for branch in target_branches]

        labs = {}
        worktrees = self._other_worktrees() if hard else {}
        # Validate the whole batch before even the first sweep can modify an archive.
        for expt_path, branch in zip(experiment_paths, target_branches):
            self._assert_safe_under_test_path(expt_path)
            if expt_path.parent.resolve() in (Path(self.test_path).resolve(), self.base_directory.resolve()):
                raise ValueError(f"Unsafe experiment directory for branch '{branch}': {expt_path}")
            if expt_path.exists():
                linked = self._check_worktree(expt_path, branch)
                if not linked and (expt_path / ".git").is_dir():
                    # A control clone can also have been switched since the last run.
                    head = (expt_path / ".git" / "HEAD").read_text().strip()
                    if head != f"ref: refs/heads/{branch}":
                        raise RuntimeError(f"{expt_path} has HEAD '{head}' instead of branch '{branch}'.")
                labs[expt_path] = self._laboratory(expt_path, sweep=True)
                if hard and linked != (expt_path.resolve() in worktrees):
                    raise RuntimeError(f"Inconsistent worktree registration for {expt_path}.")
                if worktrees.get(expt_path.resolve()):
                    raise RuntimeError(f"Cannot remove locked worktree {expt_path}.")
                if hard and linked:
                    self._check_removable(expt_path)

        for expt_path, branch in zip(experiment_paths, target_branches):
            if not expt_path.exists():
                print(f"-- Experiment path does not exist, skipping delete: {expt_path}")
                continue

            cmd = ["sweep"]
            if hard:
                cmd.append("--hard")

            print(f"-- Dry_run {dry_run}; Delete: {branch}: payu {' '.join(cmd)} in {expt_path}")
            if not dry_run:
                run_payu(expt_path, *cmd, lab_path=labs[expt_path])
                if hard and expt_path.resolve() in worktrees:
                    subprocess.run(
                        ["git", "worktree", "remove", "--", str(expt_path.resolve())],
                        cwd=self.base_directory,
                        check=True,
                        text=True,
                    )
                    if not any(expt_path.parent.iterdir()):
                        expt_path.parent.rmdir()
                elif hard:
                    shutil.rmtree(expt_path.parent)

        # remove base repository directory if no branches are using it
        if not (hard and remove_repo_dir):
            return

        # check if the repository directory still exists
        if not self.base_directory.exists():
            print(f"-- Repository directory does not exist, skipping removal: {self.base_directory}")
            return

        self._assert_safe_under_test_path(self.base_directory)

        branches_to_check = list(self.running_branches or [])
        still_used = any(
            (Path(self.test_path) / branch / self.repository_directory).exists() for branch in branches_to_check
        )

        if still_used:
            print(f"-- Repository directory still in use by other branches, not removing: {self.base_directory}")
            return

        # worktrees of branches not in running_branches still need the git repository in the base directory
        other_worktrees = self._other_worktrees()
        if other_worktrees:
            print(f"-- Repository directory still in use by other worktrees, not removing: {self.base_directory}")
            for worktree in other_worktrees:
                print(f"   -- {worktree}")
            return

        print(f"-- Dry run {dry_run}; Removing repository directory: {self.base_directory}")
        if not dry_run:
            shutil.rmtree(self.base_directory)
            print(f"-- Removed repository directory: {self.base_directory}")

    def _other_worktrees(self) -> dict[Path, bool]:
        """Map linked paths to their lock status, including temporarily missing checkouts."""
        if not (self.base_directory / ".git").is_dir():
            return {}

        listing = subprocess.run(
            ["git", "worktree", "list", "--porcelain", "-z"],
            cwd=self.base_directory,
            check=True,
            capture_output=True,
            text=True,
        ).stdout
        worktrees = {}
        for record in listing.split("\0\0"):
            fields = record.split("\0")
            if fields[0].startswith("worktree "):
                path = Path(fields[0].removeprefix("worktree ")).resolve()
                if path != self.base_directory.resolve():
                    worktrees[path] = any(field.split(" ", 1)[0] == "locked" for field in fields)
        return worktrees

    def _assert_safe_under_test_path(self, path: Path) -> None:
        """
        Ensures the given path is under the test_path to prevent accidental deletions.

        Parameters:
            path (Path): The path to check.
        """
        test_path = Path(self.test_path).resolve()
        target_path = path.resolve()

        # ensure the target path is under test_path
        try:
            target_path.relative_to(test_path)
        except ValueError as e:
            raise ValueError(
                f"Refuse to delete outside test_path. test_path: {test_path}, target_path: {target_path}"
            ) from e
