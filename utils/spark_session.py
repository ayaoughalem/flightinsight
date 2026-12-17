"""Creation unique et configuree de la SparkSession (utilisee par l'app ET par les scripts)."""
import os
import shutil
import sys

import warnings

import config

warnings.filterwarnings("ignore", category=FutureWarning, module="pyspark")


def _java_major(java_exe: str) -> int | None:
    import re
    import subprocess
    try:
        out = subprocess.run([java_exe, "-version"], capture_output=True, text=True, timeout=15)
        m = re.search(r'version "(\d+)(?:\.(\d+))?', out.stderr + out.stdout)
        if not m:
            return None
        return int(m.group(2)) if m.group(1) == "1" else int(m.group(1))
    except Exception:
        return None


def _java_candidates():
    """Dossiers JDK classiques (Windows / Linux / macOS), du plus recent au plus ancien."""
    import glob
    pats = [r"C:\Program Files\Eclipse Adoptium\jdk-*", r"C:\Program Files\Java\jdk-*", r"C:\Program Files\Microsoft\jdk-*",
            r"C:\Program Files\Amazon Corretto\jdk*", r"C:\Program Files\Zulu\zulu-*",
            "/usr/lib/jvm/*", "/Library/Java/JavaVirtualMachines/*/Contents/Home"]
    out = []
    for pat in pats:
        out += glob.glob(pat)
    return sorted(out, reverse=True)


def check_java() -> None:
    """Spark 4 exige un JDK 17 ou 21 (Java 8/11 : classes introuvables ; Java 23+ : erreur Hadoop 'getSubject').
    Si le Java actif ne convient pas, on cherche un JDK 17/21 installe et on le selectionne automatiquement."""
    # Un ancien Spark installe a la main (SPARK_HOME) casse le PySpark du projet : on l'ignore.
    os.environ.pop("SPARK_HOME", None)
    exe = "java.exe" if os.name == "nt" else "java"
    home = os.environ.get("JAVA_HOME", "").strip().strip('"').rstrip("\\/")
    cur = os.path.join(home, "bin", exe) if home else (shutil.which("java") or "")
    major = _java_major(cur) if cur and os.path.exists(cur) else None
    if major in (17, 21):
        if home:
            os.environ["JAVA_HOME"] = home
        return
    for c in _java_candidates():
        cexe = os.path.join(c, "bin", exe)
        if os.path.exists(cexe) and _java_major(cexe) in (17, 21):
            os.environ["JAVA_HOME"] = c
            os.environ["PATH"] = os.path.join(c, "bin") + os.pathsep + os.environ.get("PATH", "")
            print(f"[FlightInsight] Java {major or '?'} inadapte : utilisation de {c}", flush=True)
            return
    raise RuntimeError(
        f"Java {major or 'introuvable'} : Spark 4 exige un JDK 17 ou 21 (pas 8, 11 ni 25). "
        "Installe Temurin 21 (adoptium.net) puis relance. Voir docs/GUIDE_UTILISATION.md."
    )


def _arrow_ok() -> bool:
    try:
        import pyarrow  # noqa: F401
        return True
    except Exception:
        return False


def get_spark(app_name: str = "FlightInsight", shuffle_partitions: int = 8,
              memory: str | None = None, extra: dict | None = None):
    """Retourne (ou recree) la SparkSession locale.

    - le meme interpreteur Python est impose au driver et aux workers (evite l'erreur
      classique 'Python worker failed to connect back' sous Windows) ;
    - l'UI Spark est desactivee (moins de ports ouverts, demarrage plus rapide) ;
    - Arrow accelere toPandas() quand pyarrow est installe.
    """
    check_java()
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    from pyspark.sql import SparkSession

    memory = memory or os.environ.get("FLIGHTINSIGHT_SPARK_MEMORY", "3g")
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory", memory)
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
    )
    if _arrow_ok():
        builder = builder.config("spark.sql.execution.arrow.pyspark.enabled", "true")
    for k, v in (extra or {}).items():
        builder = builder.config(k, v)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def get_data_path(name: str) -> str:
    """Compatibilite avec l'ancien dashboard : chemin Parquet d'une table ('flights', 'airlines', 'airports')."""
    return config.processed(name)
