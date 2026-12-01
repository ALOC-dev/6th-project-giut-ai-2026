"""Lambda 배포용 zip 빌드 (x86_64, Python 3.13)

pip에 대상 플랫폼을 지정하므로 어느 OS에서 실행해도 Lambda(리눅스 x86_64)용 바이너리 패키지를 받는다.
결과: build/lambda.zip (zip 루트에 src/ 내용과 의존성이 함께 들어가며 핸들러는 main.lambda_handler)

사용법: python scripts/build_lambda.py
"""

from pathlib import Path
import shutil
import subprocess
import sys
import zipfile

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
BUILD = ROOT / "build"
PACKAGE = BUILD / "lambda"
ZIP_PATH = BUILD / "lambda.zip"

# Lambda 함수 설정(아키텍처, 런타임)과 맞출 것
# python3.13 런타임은 Amazon Linux 2023(glibc 2.34)이므로 manylinux_2_34 이하 wheel 모두 사용 가능
# (pillow 13처럼 manylinux2014 wheel을 더 이상 배포하지 않는 패키지가 있어 새 태그도 허용)
PLATFORMS = [
    "manylinux_2_34_x86_64",
    "manylinux_2_28_x86_64",
    "manylinux2014_x86_64",
]
PYTHON_VERSION = "3.13"

# 배포 패키지에 넣지 않을 파일
EXCLUDE_DIRS = {"__pycache__"}
EXCLUDE_SUFFIXES = {".pyc", ".pyo"}
EXCLUDE_FILES = {"requirements.txt"}

# Lambda 직접 업로드 제한 (zip 50MB, 압축 해제 250MB)
MAX_ZIP_MB = 50
MAX_UNZIPPED_MB = 250


def install_dependencies() -> None:
    subprocess.run(
        [
            sys.executable,
            "-m",
            "pip",
            "install",
            "--requirement",
            str(SRC / "requirements.txt"),
            "--target",
            str(PACKAGE),
            *(arg for platform in PLATFORMS for arg in ("--platform", platform)),
            "--python-version",
            PYTHON_VERSION,
            "--implementation",
            "cp",
            "--only-binary=:all:",
            "--upgrade",
            "--no-compile",
            "--disable-pip-version-check",
            "--quiet",
        ],
        check=True,
    )


def copy_source() -> None:
    for path in SRC.rglob("*"):
        relative = path.relative_to(SRC)
        if any(part in EXCLUDE_DIRS for part in relative.parts):
            continue
        if path.is_dir() or path.suffix in EXCLUDE_SUFFIXES or path.name in EXCLUDE_FILES:
            continue
        target = PACKAGE / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(path, target)


def make_zip() -> tuple[float, float]:
    unzipped = 0
    with zipfile.ZipFile(ZIP_PATH, "w", zipfile.ZIP_DEFLATED) as archive:
        for path in sorted(PACKAGE.rglob("*")):
            relative = path.relative_to(PACKAGE)
            if path.is_dir() or any(part in EXCLUDE_DIRS for part in relative.parts):
                continue
            if path.suffix in EXCLUDE_SUFFIXES:
                continue
            archive.write(path, relative.as_posix())
            unzipped += path.stat().st_size
    return ZIP_PATH.stat().st_size / 1024 / 1024, unzipped / 1024 / 1024


def main() -> None:
    shutil.rmtree(PACKAGE, ignore_errors=True)
    ZIP_PATH.unlink(missing_ok=True)
    PACKAGE.mkdir(parents=True)

    print(f"의존성 설치 (x86_64 Linux, Python {PYTHON_VERSION})")
    install_dependencies()
    print("소스 복사")
    copy_source()
    zip_mb, unzipped_mb = make_zip()

    print(f"완료: {ZIP_PATH} (zip {zip_mb:.1f}MB, 압축 해제 {unzipped_mb:.1f}MB)")
    if zip_mb > MAX_ZIP_MB:
        print(f"주의: zip이 {MAX_ZIP_MB}MB를 넘어 직접 업로드할 수 없음 (S3 경유 업로드 필요)")
    if unzipped_mb > MAX_UNZIPPED_MB:
        print(f"주의: 압축 해제 크기가 Lambda 제한 {MAX_UNZIPPED_MB}MB를 넘음")


if __name__ == "__main__":
    main()
