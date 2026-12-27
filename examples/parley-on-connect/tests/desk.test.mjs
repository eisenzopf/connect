import test from "node:test";
import assert from "node:assert/strict";
import { mkdtemp } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { ContactDesk, numbers } from "../fixtures/desk.mjs";

test("the simulated phones answer only their own page and keep the consent records to the operator", async () => {
    const desk = await ContactDesk.start({ stateDirectory: await mkdtemp(join(tmpdir(), "desk-")), tones: { owner: 300 }, people: { owner: { label: "Owner", markerHz: 300 }, organizer: { label: "Organizer", markerHz: 900 } } });
    try {
        const act = (body, headers = { "X-Parley-Request": "1" }) => fetch(desk.origin + "/act", { method: "POST", headers, body: JSON.stringify(body) });
        assert.equal((await fetch(desk.origin + "/")).status, 200); assert.equal((await fetch(desk.origin + "/grants")).status, 401);
        assert.equal((await act({ phone: "organizer", action: "switch-off" }, {})).status, 404);
        for (const body of [{ phone: "nobody", action: "answer" }, { phone: "organizer", action: "answer" }, { phone: "organizer", action: "repeat" }, { phone: "organizer", action: "unknown" }])
            assert.equal((await act(body)).status, 409, JSON.stringify(body));
        const changes = await fetch(desk.origin + "/changes"), reader = changes.body.getReader(); await reader.read();
        assert.equal((await act({ phone: "organizer", action: "switch-off" })).status, 200);
        assert.match(new TextDecoder().decode((await reader.read()).value), /^data: 1/); await reader.cancel();
        assert.equal((await (await fetch(desk.origin + "/state")).json()).phones.find(phone => phone.name === "organizer").reachable, false);
        desk.consent([{ name: "organizer", conversationId: "trip" }], "http://127.0.0.1:1");
        const token = desk.serverEnvironment.CONNECT_SMS_AUTHORITY_TOKEN, grants = await (await fetch(desk.origin + "/grants", { headers: { Authorization: "Bearer " + token } })).json();
        assert.deepEqual(grants.grants.map(grant => [grant.phone, grant.conversation_id]), [[numbers.organizer, "trip"]]);
        assert.ok(!JSON.stringify(await (await fetch(desk.origin + "/state")).json()).includes(token));
    } finally { await desk.close(); }
});
