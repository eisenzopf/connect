#!/usr/bin/env python3
"""Prepare an isolated installed Python native consumer; never contact a server."""
import argparse
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import venv

from check_python_helper import ROOT, digest


def prepare(output, build_python=Path(sys.executable)):
    output=Path(output).absolute()
    assert output.resolve().is_relative_to((ROOT/'.local').resolve())
    output.mkdir(mode=0o700,parents=True,exist_ok=False)
    evidence=output/(output.name+'-installation')
    environment=dict(os.environ,PYTHONNOUSERSITE='1',PYTHONDONTWRITEBYTECODE='1')
    for key in ('PYTHONPATH','PYTHONHOME','PYTHONUSERBASE'):environment.pop(key,None)
    with (output/'prepare.log').open('wb') as log:
        child=subprocess.Popen([sys.executable,str(ROOT/'sdk/tests/check_python_installation.py'),
            '--output',str(evidence),'--build-python',str(Path(build_python).absolute())],
            cwd=ROOT,env=environment,stdout=log,stderr=subprocess.STDOUT,start_new_session=True)
        try:child.wait(timeout=180)
        except subprocess.TimeoutExpired:
            os.killpg(child.pid,signal.SIGTERM)
            try:child.wait(timeout=5)
            except subprocess.TimeoutExpired:
                os.killpg(child.pid,signal.SIGKILL);child.wait(timeout=5)
            raise AssertionError('Installed Python package preparation deadline elapsed') from None
        assert child.returncode==0,'Installed Python package preparation failed; private log retained'
    installation=json.loads((evidence/'summary.json').read_text())
    assert installation['passed'] and installation['source_inputs_unchanged']
    # The installation check deletes its own external project. Install the
    # same verified wheel into a project that outlives this preparation.
    wheel=ROOT/'dist/sdk/python'/evidence.name/installation['wheel_name']
    assert digest(wheel)==installation['wheel_sha256']
    project=output/'project';project.mkdir(mode=0o700)
    venv.EnvBuilder(with_pip=False,symlinks=True).create(project/'venv')
    python=project/'venv/bin/python'
    with (output/'install.log').open('wb') as log:
        subprocess.run([sys.executable,'-m','pip','--python',str(python),'install','--no-cache-dir',
            '--disable-pip-version-check','--no-index','--no-deps',str(wheel)],cwd=project,env=environment,
            stdout=log,stderr=subprocess.STDOUT,check=True,timeout=60)
    observed=json.loads(subprocess.check_output([str(python),'-I','-c',
        'import connect_sdk,json,sys; print(json.dumps({"path":connect_sdk.__path__[0],"version":sys.version.split()[0]}))'],
        cwd=project,env=environment,text=True,timeout=10))
    installed=Path(observed['path'])
    expected={p.name:digest(p) for p in (ROOT/'sdk/python/connect_sdk').iterdir() if p.is_file()}
    actual={p.name:digest(p) for p in installed.iterdir() if p.is_file()}
    assert actual==expected
    codec=project/'packet_codec.py'
    shutil.copyfile(ROOT/'examples/sdk-media/packet_codec.py',codec)
    consumer=project/'native-consume.py'
    shutil.copyfile(ROOT/'sdk/tests/python_native_server_consumer.py',consumer)
    movement=project/'movement-consume.py'
    shutil.copyfile(ROOT/'sdk/tests/python_movement_server_consumer.py',movement)
    administrative=project/'admin-consume.py'
    shutil.copyfile(ROOT/'sdk/tests/python_administrative_server_consumer.py',administrative)
    consultation=project/'consultation-consume.py'
    shutil.copyfile(ROOT/'sdk/tests/python_consultation_server_consumer.py',consultation)
    custody=project/'custody-consume.py'
    shutil.copyfile(ROOT/'sdk/tests/python_custody_server_consumer.py',custody)
    application=project/'application-consume.py'
    shutil.copyfile(ROOT/'sdk/tests/python_application_server_consumer.py',application)
    view=project/'view-consume.py'
    shutil.copyfile(ROOT/'sdk/tests/python_view_server_consumer.py',view)
    result={'application_consumer':str(application.relative_to(ROOT)),'application_consumer_sha256':digest(application),
        'view_consumer':str(view.relative_to(ROOT)),'view_consumer_sha256':digest(view),
        'custody_consumer':str(custody.relative_to(ROOT)),'custody_consumer_sha256':digest(custody),
        'codec_utility_sha256':digest(codec),'profile':'python-native-package/1','python':str(python.relative_to(ROOT)),
        'consumer':str(consumer.relative_to(ROOT)),'consumer_sha256':digest(consumer),
        'movement_consumer':str(movement.relative_to(ROOT)),'movement_consumer_sha256':digest(movement),
        'administrative_consumer':str(administrative.relative_to(ROOT)),'administrative_consumer_sha256':digest(administrative),
        'consultation_consumer':str(consultation.relative_to(ROOT)),'consultation_consumer_sha256':digest(consultation),
        'wheel_sha256':installation['wheel_sha256'],'installed_dist_matches':True,
        'installed_dist_sha256':actual,'python_version':observed['version'],
        'synthetic_http_workers_joined':installation['consumer']['owned_workers_joined'],
        'native_server_qualified':False,'publication':False}
    (output/'package-result.json').write_text(json.dumps(result,indent=2)+'\n')
    return result


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output',type=Path,required=True)
    parser.add_argument('--build-python',type=Path,default=Path(sys.executable))
    args=parser.parse_args()
    print(json.dumps(prepare(args.output,args.build_python)))
