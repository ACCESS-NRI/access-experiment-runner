"""
Tests for running and deleting experiments that the experiment generator made as git worktrees
(`use_worktrees: true`), with a real git repository.
"""

import subprocess
from pathlib import Path

import git
import pytest

import experiment_runner.experiment_runner as exp_runner

REPO_DIR = "test_repo"


def init_repo(path: Path) -> git.Repo:
    repo = git.Repo.init(path, initial_branch="main")
    with repo.config_writer() as config:
        config.set_value("user", "name", "Test User")
        config.set_value("user", "email", "test@example.com")
        config.set_value("commit", "gpgsign", "false")
    (path / "config.yaml").write_text("queue: normal\n")
    repo.index.add(["config.yaml"])
    repo.index.commit("Initial commit")
    return repo


@pytest.fixture
def test_path(tmp_path: Path) -> Path:
    """
    A test_path laid out as the generator does with `use_worktrees`: the base directory on the control
    branch, and a worktree per perturbation branch at <test_path>/<branch>/<repo_dir>.
    """
    test_path = tmp_path / "tests"
    repo = init_repo(test_path / REPO_DIR)
    repo.create_head("ctrl").checkout()
    for branch in ["perturb_1", "perturb_2"]:
        repo.git.worktree("add", "-b", branch, str(test_path / branch / REPO_DIR), "ctrl")
    return test_path


@pytest.fixture
def worktree_indata(test_path: Path) -> dict:
    return {
        "test_path": test_path,
        "repository_directory": REPO_DIR,
        "running_branches": ["ctrl", "perturb_1", "perturb_2"],
        "nruns": [1, 1, 1],
        "keep_uuid": True,
        "startfrom_restart": ["cold", "cold", "cold"],
    }


@pytest.fixture
def payu_sweeps(monkeypatch) -> list:
    """
    Record payu commands instead of running them, and run git commands for real.
    """
    calls = []
    real_run = subprocess.run

    def run(cmd, **kwargs):
        if cmd[0] == "payu":
            calls.append((cmd, Path(kwargs["cwd"])))
            return subprocess.CompletedProcess(cmd, 0)
        return real_run(cmd, **kwargs)

    monkeypatch.setattr(exp_runner.subprocess, "run", run)
    return calls


def listed_worktrees(test_path: Path) -> list[str]:
    listing = git.Repo(test_path / REPO_DIR).git.worktree("list", "--porcelain")
    return [line.removeprefix("worktree ") for line in listing.splitlines() if line.startswith("worktree ")]


def test_run_uses_worktrees_in_place_and_clones_the_rest(test_path, worktree_indata, patch_runner, monkeypatch, capsys):
    def no_repo(path):
        raise AssertionError(f"a worktree must not be fetched or pulled: {path}")

    monkeypatch.setattr(exp_runner.git, "Repo", no_repo)

    exp_runner.ExperimentRunner(worktree_indata).run()

    # only ctrl, which lives in the base directory, is cloned
    assert [call["branch"] for call in patch_runner.payu.clone_calls] == ["ctrl"]
    assert patch_runner.pbs.calls == [
        (test_path / branch / REPO_DIR, 1) for branch in worktree_indata["running_branches"]
    ]
    assert capsys.readouterr().out.count("is a worktree of") == 2


def test_run_rejects_a_worktree_on_another_branch(test_path, worktree_indata, patch_runner):
    # patch_runner replaces git.Repo, so run the git command directly
    git.cmd.Git(test_path / "perturb_1" / REPO_DIR).switch("-c", "other")

    with pytest.raises(RuntimeError, match="instead of branch 'perturb_1'"):
        exp_runner.ExperimentRunner(worktree_indata).run()


def test_base_worktree_head_only_recognises_worktrees_of_the_base_repository(test_path, worktree_indata, tmp_path):
    runner = exp_runner.ExperimentRunner(worktree_indata)
    assert runner._base_worktree_head(test_path / "perturb_1" / REPO_DIR) == "ref: refs/heads/perturb_1"

    # the base directory itself and a plain clone have a .git directory
    assert runner._base_worktree_head(test_path / REPO_DIR) is None
    clone_dir = tmp_path / "clone"
    git.Repo.clone_from(test_path / REPO_DIR, clone_dir)
    assert runner._base_worktree_head(clone_dir) is None

    # a worktree of another repository
    other = init_repo(tmp_path / "other")
    other.git.worktree("add", "-b", "perturb_9", str(tmp_path / "other_worktree"))
    assert runner._base_worktree_head(tmp_path / "other_worktree") is None

    # a .git file that is not a gitdir pointer
    odd = tmp_path / "odd"
    odd.mkdir()
    (odd / ".git").write_text("something else\n")
    assert runner._base_worktree_head(odd) is None


def test_hard_delete_of_a_worktree_removes_it_and_keeps_the_branch(test_path, worktree_indata, payu_sweeps):
    runner = exp_runner.ExperimentRunner(worktree_indata)

    runner.delete_experiments(branches=["perturb_1"], hard=True)

    assert payu_sweeps == [(["payu", "sweep", "--hard"], test_path / "perturb_1" / REPO_DIR)]
    assert not (test_path / "perturb_1").exists()
    assert str(test_path / "perturb_1" / REPO_DIR) not in listed_worktrees(test_path)
    assert "perturb_1" in git.Repo(test_path / REPO_DIR).heads


def test_remove_repo_dir_refuses_while_other_worktrees_use_it(test_path, worktree_indata, payu_sweeps, capsys):
    runner = exp_runner.ExperimentRunner({**worktree_indata, "running_branches": ["perturb_1"]})

    runner.delete_experiments(all_branches=True, hard=True, remove_repo_dir=True)

    out = capsys.readouterr().out
    assert "still in use by other worktrees" in out
    assert str(test_path / "perturb_2" / REPO_DIR) in out
    assert (test_path / REPO_DIR / ".git").is_dir()


def test_remove_repo_dir_removes_it_once_no_worktree_is_left(test_path, worktree_indata, payu_sweeps):
    runner = exp_runner.ExperimentRunner({**worktree_indata, "running_branches": ["perturb_1", "perturb_2"]})

    runner.delete_experiments(all_branches=True, hard=True, remove_repo_dir=True)

    assert not (test_path / REPO_DIR).exists()


@pytest.mark.parametrize("hard", [False, True])
@pytest.mark.parametrize("detached", [False, True])
def test_delete_checks_all_heads_before_any_sweep(test_path, worktree_indata, payu_sweeps, hard, detached):
    first = test_path / "perturb_1" / REPO_DIR
    second = test_path / "perturb_2" / REPO_DIR
    repo = git.Repo(second)
    repo.git.checkout(*(["--detach"] if detached else ["-b", "other"]))

    with pytest.raises(RuntimeError, match="perturb_2"):
        exp_runner.ExperimentRunner(worktree_indata).delete_experiments(branches=["perturb_1", "perturb_2"], hard=hard)
    assert payu_sweeps == []
    assert first.exists() and second.exists()


def test_delete_rejects_a_worktree_of_another_repo(test_path, worktree_indata, payu_sweeps, tmp_path):
    other = init_repo(tmp_path / "other")
    path = test_path / "foreign" / REPO_DIR
    other.git.worktree("add", "-b", "foreign", str(path))

    with pytest.raises(RuntimeError, match="foreign"):
        exp_runner.ExperimentRunner(worktree_indata).delete_experiments(branches=["foreign"])
    assert payu_sweeps == []


def test_locked_worktree_stops_the_entire_delete_batch(test_path, worktree_indata, payu_sweeps):
    repo = git.Repo(test_path / REPO_DIR)
    path = test_path / "perturb_2" / REPO_DIR
    repo.git.worktree("lock", str(path))
    with pytest.raises(RuntimeError, match="locked"):
        runner = exp_runner.ExperimentRunner(worktree_indata)
        runner.delete_experiments(branches=["perturb_1", "perturb_2"], hard=True)
    assert payu_sweeps == []
    assert path.is_dir()


def test_hard_delete_preserves_missing_registrations_and_sibling_files(test_path, worktree_indata, payu_sweeps):
    missing = test_path / "perturb_2" / REPO_DIR
    missing.rename(test_path / "offline")
    notes = test_path / "perturb_1" / "notes.txt"
    notes.write_text("keep me")
    runner = exp_runner.ExperimentRunner(worktree_indata)
    runner.delete_experiments(branches=["perturb_1"], hard=True, remove_repo_dir=True)

    assert notes.read_text() == "keep me"
    assert str(missing) in listed_worktrees(test_path)
    assert not (test_path / "perturb_1" / REPO_DIR).exists()


@pytest.mark.parametrize("staged", [False, True])
def test_run_rejects_tracked_edits_before_submission(test_path, worktree_indata, patch_runner, staged):
    path = test_path / "perturb_2" / REPO_DIR
    (path / "config.yaml").write_text("queue: express\n")
    if staged:
        git.cmd.Git(path).add("config.yaml")
    with pytest.raises(RuntimeError, match="uncommitted"):
        exp_runner.ExperimentRunner(worktree_indata).run()
    assert patch_runner.pbs.calls == []


def test_dirty_worktree_blocks_sweep(test_path, worktree_indata, payu_sweeps):
    path = test_path / "perturb_1" / REPO_DIR
    (path / "config.yaml").write_text("queue: express\n")
    with pytest.raises(RuntimeError, match="uncommitted"):
        exp_runner.ExperimentRunner(worktree_indata).delete_experiments(branches=["perturb_1"])
    assert payu_sweeps == []


def test_untracked_payu_files_do_not_block_execution(test_path, worktree_indata, patch_runner):
    (test_path / "perturb_1" / REPO_DIR / "payu.log").write_text("untracked")
    exp_runner.ExperimentRunner(worktree_indata).run()
    assert len(patch_runner.pbs.calls) == 3


@pytest.mark.parametrize("override", ["plan", "environment", "archive"])
def test_worktree_commands_use_the_generator_lab(test_path, worktree_indata, monkeypatch, override):
    import os

    monkeypatch.delenv("PAYU_LAB_PATH", raising=False)
    path = test_path / "perturb_1" / REPO_DIR
    lab = test_path / "custom-lab"
    (path / "config.yaml").write_text("model: test\nexperiment: experiment\nmetadata: {enable: false}\n")
    repo = git.Repo(path)
    repo.index.add(["config.yaml"])
    repo.index.commit("Use a fixed experiment name")
    for kind in ("archive", "work"):
        target = lab / kind / "experiment"
        target.mkdir(parents=True)
        (path / kind).symlink_to(target, target_is_directory=True)

    if override == "plan":
        worktree_indata["lab_path"] = "../custom-lab"
    if override == "environment":
        monkeypatch.setenv("PAYU_LAB_PATH", "../custom-lab")
        worktree_indata["lab_path"] = "../ignored"
    previous = os.environ.get("PAYU_LAB_PATH")
    calls = []
    real_run = subprocess.run

    def record(cmd, **kwargs):
        if isinstance(cmd, str) or cmd[0] == "payu":
            calls.append((cmd, kwargs))
            return subprocess.CompletedProcess(cmd, 0)
        return real_run(cmd, **kwargs)

    monkeypatch.setattr(subprocess, "run", record)
    monkeypatch.setattr(exp_runner, "list_branches", lambda **kwargs: None)
    monkeypatch.setattr("experiment_runner.pbs_job_manager.output_existing_pbs_jobs", lambda: {})
    worktree_indata.update(running_branches=["perturb_1"], nruns=[1], startfrom_restart=["cold"])
    runner = exp_runner.ExperimentRunner(worktree_indata)
    runner.run()
    runner.delete_experiments(all_branches=True)

    assert [cmd[1] for cmd, _ in calls] == ["sweep", "setup", "run", "sweep"]
    for cmd, kwargs in calls:
        assert cmd[-2:] == ["--laboratory", str(lab)]
        assert kwargs["cwd"] == path
        assert kwargs["env"].get("PAYU_LAB_PATH") in (None, str(lab))
    assert os.environ.get("PAYU_LAB_PATH") == previous


def test_inconsistent_lab_stops_before_sweeping(test_path, worktree_indata, payu_sweeps, monkeypatch):
    monkeypatch.delenv("PAYU_LAB_PATH", raising=False)
    worktree_indata["lab_path"] = "../other"
    path = test_path / "perturb_2" / REPO_DIR
    (path / "archive").symlink_to(test_path / "original" / "archive" / "experiment")
    with pytest.raises(RuntimeError, match="laboratory"):
        exp_runner.ExperimentRunner(worktree_indata).delete_experiments(branches=["perturb_2"])
    assert payu_sweeps == []


def test_clone_restores_lab_override_on_failure(test_path, worktree_indata, monkeypatch):
    import os

    monkeypatch.setenv("PAYU_LAB_PATH", "../lab")

    def fail_clone(**kwargs):
        assert kwargs["lab_path"] == test_path / "lab"
        assert os.environ["PAYU_LAB_PATH"] == str(test_path / "lab")
        raise RuntimeError("clone failed")

    monkeypatch.setattr(exp_runner, "clone", fail_clone)
    runner = exp_runner.ExperimentRunner(worktree_indata)
    with pytest.raises(RuntimeError, match="clone failed"):
        runner._do_clone(test_path / "ctrl" / REPO_DIR, "ctrl")
    assert os.environ["PAYU_LAB_PATH"] == "../lab"


@pytest.mark.parametrize("hard", [False, True])
def test_real_payu_sweep_is_limited_to_one_generated_experiment(test_path, worktree_indata, monkeypatch, hard):
    from payu.metadata import HARD_SWEPT_UUID
    from ruamel.yaml import YAML

    monkeypatch.delenv("PAYU_LAB_PATH", raising=False)
    lab = test_path / "lab"
    branches = ["perturb_1", "perturb_2"]
    for index, branch in enumerate(branches, 1):
        path = test_path / branch / REPO_DIR
        uuid = f"{index:08d}-abcd-4321-8123-123456789abc"
        name = f"{REPO_DIR}-{branch}-{uuid[:8]}"
        (path / "config.yaml").write_text("model: test\nqueue: normal\n")
        metadata = path / "metadata.yaml"
        metadata.write_text(f"experiment_uuid: {uuid}\n")
        repo = git.Repo(path)
        repo.index.add(["config.yaml", "metadata.yaml"])
        repo.index.commit("Configure a local payu test experiment")
        for kind in ["archive", "work"]:
            target = lab / kind / name
            target.mkdir(parents=True)
            (target / "marker").write_text(branch)
            (path / kind).symlink_to(target, target_is_directory=True)
        (path / "archive" / "metadata.yaml").write_bytes(metadata.read_bytes())

    first = test_path / branches[0] / REPO_DIR
    second = test_path / branches[1] / REPO_DIR
    original = (second / "metadata.yaml").read_bytes()
    archive = (first / "archive").resolve(strict=True)
    work = (first / "work").resolve(strict=True)
    first_id = YAML(typ="safe").load(first / "metadata.yaml")["experiment_uuid"]
    worktree_indata["lab_path"] = "../lab"
    runner = exp_runner.ExperimentRunner(worktree_indata)
    runner.delete_experiments(branches=[branches[0]], hard=hard)

    assert not work.exists()
    assert archive.exists() is not hard
    assert first.exists() is not hard
    saved = git.Repo(test_path / REPO_DIR).git.show(f"{branches[0]}:metadata.yaml")
    assert YAML(typ="safe").load(saved)["experiment_uuid"] == (HARD_SWEPT_UUID if hard else first_id)
    assert (second / "archive" / "metadata.yaml").read_bytes() == original
    assert (second / "work" / "marker").read_text() == branches[1]
    assert (second / "archive" / "marker").read_text() == branches[1]


def test_untracked_file_stops_hard_delete_before_sweep(test_path, worktree_indata, payu_sweeps):
    notes = test_path / "perturb_2" / REPO_DIR / "notes.txt"
    notes.write_text("keep me")
    runner = exp_runner.ExperimentRunner(worktree_indata)
    with pytest.raises(RuntimeError, match="notes.txt"):
        runner.delete_experiments(branches=["perturb_1", "perturb_2"], hard=True)
    assert notes.read_text() == "keep me"
    assert payu_sweeps == []
    assert (test_path / "perturb_1" / REPO_DIR).is_dir()


@pytest.mark.parametrize("folder", ["shared lab", "user's lab", "path\\name"])
def test_sweep_rejects_paths_payu_would_split(test_path, worktree_indata, payu_sweeps, monkeypatch, folder):
    monkeypatch.delenv("PAYU_LAB_PATH", raising=False)
    worktree_indata["lab_path"] = str(test_path / folder)
    with pytest.raises(RuntimeError, match="safely"):
        exp_runner.ExperimentRunner(worktree_indata).delete_experiments(branches=["perturb_1"], hard=True)
    assert payu_sweeps == []


def test_wrong_archive_link_stops_before_payu(test_path, worktree_indata, payu_sweeps):
    path = test_path / "perturb_1" / REPO_DIR
    (path / "config.yaml").write_text("model: test\nexperiment: first\n")
    repo = git.Repo(path)
    repo.index.add(["config.yaml"])
    repo.index.commit("Set the experiment name")
    (path / "archive").symlink_to(test_path / "lab" / "archive" / "other")
    with pytest.raises(RuntimeError, match="archive"):
        exp_runner.ExperimentRunner(worktree_indata).delete_experiments(branches=["perturb_1"])
    assert payu_sweeps == []


def test_sweep_rejects_a_fixed_archive_with_another_uuid(test_path, worktree_indata, payu_sweeps, monkeypatch):
    monkeypatch.delenv("PAYU_LAB_PATH", raising=False)
    path = test_path / "perturb_1" / REPO_DIR
    repo = git.Repo(path)
    (path / "config.yaml").write_text("model: test\nexperiment: shared\n")
    (path / "metadata.yaml").write_text("experiment_uuid: first\n")
    repo.index.add(["config.yaml", "metadata.yaml"])
    repo.index.commit("Use a fixed archive")
    archive = test_path / "lab" / "archive" / "shared"
    archive.mkdir(parents=True)
    (archive / "metadata.yaml").write_text("experiment_uuid: second\n")
    (path / "archive").symlink_to(archive)
    with pytest.raises(RuntimeError, match="archive UUID"):
        exp_runner.ExperimentRunner(worktree_indata).delete_experiments(branches=["perturb_1"], hard=True)
    assert payu_sweeps == []


def test_control_clone_and_launch_reuse_base_laboratory(test_path, worktree_indata, patch_runner, monkeypatch):
    monkeypatch.delenv("PAYU_LAB_PATH", raising=False)
    lab = test_path / "custom-lab"
    (test_path / REPO_DIR / "archive").symlink_to(lab / "archive" / "control")
    runner = exp_runner.ExperimentRunner(worktree_indata)
    labs = []
    monkeypatch.setattr(runner.pbsjobmanager, "pbs_job_runs", lambda path, n, lab_path: labs.append(lab_path))
    runner.run()

    assert patch_runner.payu.clone_calls[0]["kwargs"]["lab_path"] == lab
    assert labs[0] == lab
    assert labs[1:] == [None, None]


@pytest.mark.parametrize("linked", [False, True])
def test_sweep_checks_configured_paths_even_without_links(test_path, worktree_indata, payu_sweeps, monkeypatch, linked):
    monkeypatch.delenv("PAYU_LAB_PATH", raising=False)
    branch = "perturb_1" if linked else "ctrl"
    directory = test_path / branch / REPO_DIR
    if not linked:
        git.Repo.clone_from(test_path / REPO_DIR, directory, branch=branch)
    config = directory / "config.yaml"
    config.write_text(
        f"model: test\nlaboratory: {test_path}/shared lab\nmetadata: {{enable: false}}\nexperiment: fixed\n"
    )
    repo = git.Repo(directory)
    repo.index.add(["config.yaml"])
    repo.index.commit("Use a custom laboratory with no links")

    with pytest.raises(RuntimeError, match="safely"):
        exp_runner.ExperimentRunner(worktree_indata).delete_experiments(branches=[branch], hard=True)
    assert payu_sweeps == []


@pytest.mark.parametrize("detached", [False, True])
def test_mixed_batch_checks_control_clone_head_before_any_sweep(test_path, worktree_indata, payu_sweeps, detached):
    control = test_path / "ctrl" / REPO_DIR
    repo = git.Repo.clone_from(test_path / REPO_DIR, control, branch="ctrl")
    repo.git.checkout(*(["--detach"] if detached else ["-b", "other"]))
    runner = exp_runner.ExperimentRunner(worktree_indata)
    with pytest.raises(RuntimeError, match="instead of branch 'ctrl'"):
        runner.delete_experiments(branches=["perturb_1", "ctrl"], hard=True)
    assert payu_sweeps == []
    assert control.is_dir() and (test_path / "perturb_1" / REPO_DIR).is_dir()


@pytest.mark.parametrize(
    "settings, message",
    [
        ("control: /another/checkout", "Unexpected control directory"),
        ("model: test", "Missing experiment UUID"),
        ("experiment: ../other", "Unsafe payu archive destination"),
    ],
)
def test_invalid_identity_stops_sweep(test_path, worktree_indata, payu_sweeps, monkeypatch, settings, message):
    monkeypatch.delenv("PAYU_LAB_PATH", raising=False)
    worktree_indata["lab_path"] = str(test_path / "lab")
    directory = test_path / "perturb_1" / REPO_DIR
    config = directory / "config.yaml"
    config.write_text(settings + "\n")
    repo = git.Repo(directory)
    repo.index.add(["config.yaml"])
    repo.index.commit("Configure a conflicting experiment")

    with pytest.raises(RuntimeError, match=message):
        exp_runner.ExperimentRunner(worktree_indata).delete_experiments(branches=["perturb_1"], hard=True)
    assert payu_sweeps == []
    assert config.read_text() == settings + "\n"


def test_malformed_archive_link_cannot_select_a_laboratory(test_path, worktree_indata, payu_sweeps):
    directory = test_path / "perturb_1" / REPO_DIR
    (directory / "archive").symlink_to(test_path / "unrelated" / "first")

    with pytest.raises(RuntimeError, match="Cannot identify the payu laboratory"):
        exp_runner.ExperimentRunner(worktree_indata).delete_experiments(branches=["perturb_1"])
    assert payu_sweeps == []


def test_linked_lab_resolves_before_work_directory_exists(test_path, worktree_indata, monkeypatch):
    monkeypatch.delenv("PAYU_LAB_PATH", raising=False)
    directory = test_path / "perturb_1" / REPO_DIR
    lab = test_path / "lab"
    archive = lab / "archive" / "first"
    archive.mkdir(parents=True)
    (directory / "archive").symlink_to(archive)
    (directory / "config.yaml").write_text("model: test\nexperiment: first\nmetadata: {enable: false}\n")
    repo = git.Repo(directory)
    repo.index.add(["config.yaml"])
    repo.index.commit("Set a fixed experiment name")
    runner = exp_runner.ExperimentRunner(worktree_indata)

    assert runner._laboratory(directory) == lab
    assert not (directory / "work").exists()


@pytest.mark.parametrize("base", ["/short", "/scratch", "."])
def test_default_laboratory_search_order(test_path, monkeypatch, base):
    exists = Path.exists

    def available(path):
        if path in (Path("/short"), Path("/scratch")):
            return base == "/short" or path == Path(base)
        return exists(path)

    monkeypatch.setattr(Path, "exists", available)
    monkeypatch.setenv("PROJECT", "default-project")
    config = {"model": "test", "user": "alice"}
    resolve = exp_runner.ExperimentRunner._configured_laboratory
    assert resolve(test_path, config) == test_path / base / "default-project" / "alice" / "test"
    config.update(shortpath="../storage", laboratory="ocean")
    assert resolve(test_path, config) == test_path.parent / "storage" / "alice" / "ocean"


def test_hard_delete_rejects_symlink_to_another_branch(test_path, worktree_indata, payu_sweeps):
    (test_path / "alias").symlink_to(test_path / "perturb_1", target_is_directory=True)

    with pytest.raises(RuntimeError, match="through a symlink"):
        exp_runner.ExperimentRunner(worktree_indata).delete_experiments(branches=["alias"], hard=True)
    assert payu_sweeps == []
    assert (test_path / "perturb_1" / REPO_DIR).is_dir()


@pytest.mark.parametrize("branch", [".", REPO_DIR])
def test_hard_delete_rejects_workspace_and_base_as_branch(test_path, worktree_indata, payu_sweeps, branch):
    with pytest.raises(ValueError, match="Unsafe experiment directory"):
        exp_runner.ExperimentRunner(worktree_indata).delete_experiments(branches=[branch], hard=True)
    assert payu_sweeps == []
    assert (test_path / REPO_DIR / ".git").is_dir()


def test_replaced_checkout_cannot_be_deleted_as_a_clone(test_path, worktree_indata, payu_sweeps):
    path = test_path / "perturb_2" / REPO_DIR
    path.rename(test_path / "moved")
    path.mkdir()
    notes = path / "notes.txt"
    notes.write_text("preserve this replacement")

    with pytest.raises(RuntimeError, match="Inconsistent worktree registration"):
        exp_runner.ExperimentRunner(worktree_indata).delete_experiments(branches=["perturb_1", "perturb_2"], hard=True)
    assert payu_sweeps == []
    assert notes.read_text() == "preserve this replacement"
    assert str(path) in listed_worktrees(test_path)
