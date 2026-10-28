"""Test-only native plan fixture transport; contains no SQL conversion."""
import subprocess
from pathlib import Path
from test_worker_resources import quote

KINDS={'int64':0,'int32':5,'text':3,'boolean':2,'date':4}

def source_plan(binding, generator, root, name):
    root=Path(root);descriptor=root/(name+'.source');output=root/(name+'.source.bound')
    snapshot=binding['snapshot']
    text=quote(binding['source'])+' 1 '+quote(snapshot['table_id'])+' '+str(snapshot['catalog_revision'])+' '+quote(snapshot['metadata_uri'])+' '+str(snapshot['snapshot_id'])+'\n'
    fields=binding['mapping']['fields'];text+=str(len(fields))+'\n'
    for field in fields:
        text+=str(field['field_id'])+' '+quote(field['name'])+' '+str(KINDS[field['type']])+' 0 0 '+str(int(field['nullable']))+'\n'
    descriptor.write_text(text)
    subprocess.run([str(generator),'descriptor',str(descriptor),str(output)],check=True,timeout=30)
    return output

def make_plan(generator, shape, source, output):
    subprocess.run(list(map(str,[generator,shape,source,output])),check=True,timeout=30)
    return Path(output)
