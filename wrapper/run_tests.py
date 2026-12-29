"""Dockerfile 의 test 단계가 돌리는 테스트 실행기.

새로 더해진 test_incident_*.py 가 기존 테스트의 결과를 바꾸지 못하게 프로세스를 나눈다.
한 프로세스로 돌면 새 파일 하나가 모으는 순간 os._exit(0) 으로 끝내 기존 테스트를 모두 끄고 초록을 낼 수 있다.
한계: 자기 파일의 테스트를 헛돌게 하는 새 테스트는 드러나지 않는다 — 사람이 읽는다.
"""
import subprocess
import sys
import xml.etree.ElementTree as ElementTree
from pathlib import Path

WRAPPER_DIRECTORY = Path(__file__).resolve().parent
RESULT_FILE = WRAPPER_DIRECTORY / "test-result.xml"
INCIDENT_PREFIX = "test_incident_"


def find_incident_tests() -> list[str]:
    paths = []
    for path in sorted((WRAPPER_DIRECTORY / "src").rglob("*")):
        if "__pycache__" in path.parts or not path.name.lower().startswith(INCIDENT_PREFIX):
            continue
        relative_path = path.relative_to(WRAPPER_DIRECTORY).as_posix()
        # 대소문자가 다르거나 폴더이면 어느 쪽에서도 돌지 않거나 기존 테스트와 섞인다 — 조용히 넘기지 않는다
        if not (path.is_file() and path.name.startswith(INCIDENT_PREFIX) and path.suffix == ".py"):
            sys.exit(f"{relative_path}: 새 테스트는 {INCIDENT_PREFIX}*.py 꼴의 파일이어야 한다")
        paths.append(relative_path)
    return paths


def run_pytest(label: str, *arguments: str) -> None:
    RESULT_FILE.unlink(missing_ok=True)     # 남아 있던 결과를 이번 것으로 읽지 않는다
    exit_code = subprocess.run(
        [sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", f"--junitxml={RESULT_FILE}", *arguments],
        cwd=WRAPPER_DIRECTORY,
    ).returncode
    if not RESULT_FILE.is_file():
        sys.exit(f"{label}: 결과 파일이 없다 (종료 코드 {exit_code})")
    suites = list(ElementTree.parse(RESULT_FILE).getroot().iter("testsuite"))

    def total(attribute: str) -> int:
        return sum(int(suite.get(attribute)) for suite in suites)

    skipped = total("skipped")
    passed = total("tests") - skipped - total("failures") - total("errors")
    print(f"{label} passed={passed} skipped={skipped}", flush=True)
    if exit_code != 0:
        sys.exit(f"{label}: 실패 (종료 코드 {exit_code})")
    if passed <= 0:
        sys.exit(f"{label}: 통과한 테스트가 없다")


if __name__ == "__main__":
    incident_tests = find_incident_tests()
    # 기존 테스트가 먼저다 — 결과를 읽고 찍은 뒤에야 새 파일이 돈다
    run_pytest("existing-tests", f"--ignore-glob=*/{INCIDENT_PREFIX}*")
    for incident_test in incident_tests:
        run_pytest(f"incident-tests file={incident_test}", incident_test)
