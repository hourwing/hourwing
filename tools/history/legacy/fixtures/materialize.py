"""Materialize the P1 fixture suite from local Git objects and two explicitly supplied archives."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import zipfile

HERE=Path(__file__).resolve().parent
def sha(b):return hashlib.sha256(b).hexdigest()
def json_bytes(x):return (json.dumps(x,sort_keys=True,ensure_ascii=False,indent=2)+"\n").encode()
def need(value,message):
    if not value:raise ValueError(message)
def git_blob(repo,entry):
    env={k:v for k,v in os.environ.items() if not k.startswith("GIT_")}
    env.update({"GIT_ALLOW_PROTOCOL":"","GIT_NO_LAZY_FETCH":"1","GIT_OPTIONAL_LOCKS":"0","GIT_TERMINAL_PROMPT":"0",
                "GIT_CONFIG_NOSYSTEM":"1","GIT_CONFIG_GLOBAL":os.devnull,"GIT_NO_REPLACE_OBJECTS":"1"})
    p=subprocess.run(["git","--no-optional-locks","-C",str(repo),"cat-file","blob",entry["commit"]+":"+entry["path"]],
                     capture_output=True,env=env)
    need(p.returncode==0 and sha(p.stdout)==entry["sha256"],"missing or changed pinned Git source")
    return p.stdout
def main(args):
    pins=json.loads((HERE/"pins.json").read_bytes())
    output=args.out.absolute()
    need(not output.exists() and not output.is_symlink(),"choose a fresh output directory")
    need(output.parent.is_dir(),"output parent must exist")
    need(sha(args.archive.read_bytes())==pins["projection_archive_sha256"],"projection archive SHA differs")
    corpus=args.corpus.read_bytes()
    need(sha(corpus)==pins["corpus_sha256"],"corpus SHA differs")
    with tempfile.TemporaryDirectory(dir=output.parent.resolve(),prefix=".fixture-stage-") as tmp:
        stage=Path(tmp)/"package"
        inputs=stage/"inputs";inputs.mkdir(parents=True)
        for name,digest in pins["runner"].items():
            b=(HERE/"runner"/name).read_bytes()
            need(sha(b)==digest,"runner source SHA differs")
            (stage/name).write_bytes(b)
        catalog=pins["git_sources"]
        (inputs/"origins.json").write_bytes(json_bytes(catalog))
        sources={entry["sha256"]:git_blob(args.repo,entry) for entry in catalog["files"].values()}
        with zipfile.ZipFile(inputs/"sources.zip","w") as z:
            for key,b in sorted(sources.items()):
                z.writestr(zipfile.ZipInfo(key),b,compress_type=zipfile.ZIP_DEFLATED)
        with zipfile.ZipFile(args.archive) as z:
            allow=pins["archive_members"]
            need(sorted(z.namelist())==sorted(allow),"archive contains missing, duplicate or unlisted input")
            for name,expected in allow.items():
                b=z.read(name)
                need(sha(b)==expected,"archive member SHA differs")
                target=inputs/name
                if not target.resolve().is_relative_to(inputs):raise ValueError("invalid input path")
                target.parent.mkdir(parents=True,exist_ok=True)
                target.write_bytes(b)
        (inputs/"corpus.jsonl.gz").write_bytes(corpus)
        stage.rename(output)
    print("Pinned offline fixture inputs ready.")
if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    for name in ("repo","archive","corpus","out"):p.add_argument("--"+name,required=True,type=Path)
    main(p.parse_args())
