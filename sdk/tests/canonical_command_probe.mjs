// Sends canonical commands, one JSON line each, through the public
// CanonicalHttpClient, and prints what came back. The credential comes from
// the private spec file named on the command line and is never printed.
import {readFile} from 'node:fs/promises';
import {createInterface} from 'node:readline';
import {pathToFileURL} from 'node:url';
const {CanonicalHttpClient}=await import(process.env.CONNECT_TYPESCRIPT_SDK?pathToFileURL(process.env.CONNECT_TYPESCRIPT_SDK).href:'../typescript/dist/index.js');
const spec=JSON.parse(await readFile(process.argv[2],'utf8'));
const client=new CanonicalHttpClient({endpoint:spec.endpoint,credential:spec.credential});
for await(const line of createInterface({input:process.stdin})){
 const {type,payload,scope}=JSON.parse(line);
 let answer;
 try{answer={frames:await client.request(type,payload,scope,{timeoutMs:15000})};}
 catch(error){answer={refused:{kind:error?.kind??String(error),certainty:error?.certainty??null,problem:error?.problem??null}};}
 process.stdout.write(JSON.stringify(answer)+'\n');
}
