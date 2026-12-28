import { BrowserAppMedia } from "./media.mjs";
import { hasLiveMediaBinding, sessionAllowsMedia } from "./media-session.mjs";
import { browserCaptureSupport } from "/sdk/browser.js";
const $ = id => document.getElementById(id);
let actor = "owner", epoch = 0, working = false, switching = false, pending = null, storageBlocked = false, selectedId = null;
let historyCursor = null, assistant = { mode: "manual", voice: false }, nextHistory = null, nextConversations = null, current = null, contacts = [], timer;
let networkNeedsReconnect = false, about = null;
const requests = new Set(), previews = new Set(); let captureEpoch = 0, media = null;
const label = { "conversation.create": "Create conversation", "message.send": "Send message", "session.invite": "Invite",
    "conversation.participant.add": "Add person", "session.consult": "Ask for a private talk", "session.consult.return": "Return the call",
    "session.handoff": "Hand over the call", "operation.cancel": "Cancel an open step", "connection.replace": "Continue on the phone",
    "session.accept": "Accept invitation", "session.reject": "Decline invitation", "session.cancel": "Cancel invitation",
    "session.end": "End session", "connection.update": "Update media", "connection.offer": "Join media",
    "connection.end": "End connection", "stream.subscribe": "Listen", "stream.unsubscribe": "Stop listening" };
const explanations = {
    "app-consent-required": "Agree to speak on this call first.",
    "app-consultation-unavailable": "A private talk needs you, the assistant and the other person in the same call. Refresh and try again.",
    "app-consultation-over": "This private talk is over. Ask again.",
    "app-phone-unavailable": "Only a call in which you and one other person are connected can go on at your phone. Refresh and try again.",
    "app-citation-unavailable": "You can't read that message any more, so it can't be quoted.",
    "app-file-size": "Choose a file between 1 byte and 32 KB.",
    "app-files-unavailable": "File sharing is not configured for this participant.",
    "offline-or-uncertain": "Connection unavailable or outcome uncertain. Recover the original action.",
    "permission-denied": "Access refused. Reconnect with current access before trying again.",
    "app-resync-required": "The saved view is no longer current. Refresh the conversation.",
    "resync-required": "The saved view is no longer current. Refresh the conversation.",
    "app-session-expired": "The local app restarted or your session expired. Reload this page.",
    "app-reconnecting": "Reconnecting. Wait for current access before recovering the original action.",
    "app-needs-reconnect": "Reconnect to refresh current access and original outcomes.",
    "app-local-state": "Recovery state could not be saved. The action has not been sent.",
    "app-corrupt-local-state": "Saved recovery state is unreadable. Do not repeat the action.",
    "different-original-intent": "This saved action has different contents. Recover its original outcome.",
    "invalid-app-request": "Check the selected people and action, then try again.",
    "validation": "Check the selected people and action, then refresh the current conversation.",
    "conflict": "The conversation changed. Refresh to read its current state before choosing another action.",
    "configuration": "The configured client is unavailable. Check local setup and reconnect.",
    "unsupported": "This action is unavailable with the current capabilities.",
    "unsupported-app-action": "This action is unavailable with the current capabilities.",
    "app-media-denied": "Microphone or camera permission denied. You can continue with text.",
    "app-media-busy": "This connection is already sharing media in another page.",
    "app-media-stopped": "Media stopped. Refresh the connection before starting again.",
    "app-media-permission-timeout": "Permission is still pending. No device is active.",
    "app-media-playback": "Playback paused or unavailable. Start media again from this page.",
    "app-media-network": "Media connection unavailable. Reconnect before starting media again.",
    "app-media-device-ended": "The selected device stopped. Choose Start media to try again.",
    "app-media-capture": "Media capture unavailable. Check browser device settings.",
    "app-media-codec": "The negotiated media format is unavailable in this browser.",
    "action-refused": "The action was refused. Check the current conversation and permissions.",
};
function notice(text, error = false) { $("notice").textContent = text; $("notice").dataset.error = String(error); }
function problem(error) { if (error.code !== "view-changed") notice(explanations[error.code] ?? "Action unavailable. Refresh or recover the original action.", true); }
function node(tag, text) { const value = document.createElement(tag); if (text !== undefined) value.textContent = text; return value; }
function button(text, action, mutation = false) {
    const value = node("button", text); value.type = "button"; value.className = "secondary";
    if (mutation) value.dataset.mutation = "";
    value.addEventListener("click", () => Promise.resolve().then(action).catch(problem)); return value;
}
function recoveryButton(text, action) {
    const value = button(text, action); value.dataset.recovery = "";
    value.disabled = working || switching || networkNeedsReconnect || navigator.onLine === false; return value;
}
const savedKey = () => "parley-original-action-" + actor;
function readPending() {
    storageBlocked = false;
    try {
        const raw = localStorage.getItem(savedKey()); pending = raw === null ? null : JSON.parse(raw);
        if (pending && (Object.keys(pending).sort().join() !== "key,operationId" ||
            typeof pending.key !== "string" || !/^[A-Za-z0-9._~-]{1,128}$/.test(pending.key) ||
            (pending.operationId !== null && (typeof pending.operationId !== "string" || !/^[A-Za-z0-9._~-]{1,128}$/.test(pending.operationId))))) throw Error();
    } catch { storageBlocked = true; problem({ code: "app-corrupt-local-state" }); }
}
function savePending(value) {
    try { if (value) localStorage.setItem(savedKey(), JSON.stringify(value)); else localStorage.removeItem(savedKey()); pending = value; }
    catch { storageBlocked = true; throw Object.assign(Error(), { code: "app-local-state" }); }
}
function controls() {
    for (const value of document.querySelectorAll("[data-mutation]")) value.disabled = working || switching || networkNeedsReconnect || storageBlocked || Boolean(pending) ||
        navigator.onLine === false || (value.closest("#message-form,#invite-form") !== null && (!selectedId || !current || current.conversation.closed));
    $("stop-media").disabled = !media;
    $("reconnect").disabled = working || switching || navigator.onLine === false; $("actor").disabled = working || switching || networkNeedsReconnect;
    for (const value of document.querySelectorAll("[data-recovery]")) value.disabled = working || switching || networkNeedsReconnect || navigator.onLine === false;
}
function clearView() {
    void stopMedia(); stopPreview(); current = null; mention(null);
    for (const id of ["timeline", "sessions", "connections", "participants"]) $(id).replaceChildren();
    $("assistant-voice").hidden = true; $("takeover").hidden = true; $("add-people").replaceChildren();
    $("conversation-title").textContent = selectedId ? "Conversation unavailable" : "Choose a conversation";
    $("more-messages").hidden = true; controls();
}
function retire() { epoch++; for (const request of requests) request.abort(); requests.clear(); }
async function api(path, input = {}) {
    if (networkNeedsReconnect && path !== "reconnect") throw Object.assign(Error(), { code: "app-needs-reconnect" });
    const captured = epoch, controller = new AbortController(), timeout = setTimeout(() => controller.abort(), 8000);
    requests.add(controller);
    try {
        if (navigator.onLine === false) throw Error();
        const response = await fetch("/api/" + path, { method: "POST", credentials: "same-origin", redirect: "error",
            cache: "no-store", referrerPolicy: "no-referrer", headers: { "Content-Type": "application/json", "X-Parley-Request": "1" },
            body: JSON.stringify(input), signal: controller.signal });
        if (!response.body) throw Error();
        const reader = response.body.getReader(), chunks = []; let size = 0;
        try {
            while (true) {
                const next = await reader.read(); if (next.done) break;
                size += next.value.byteLength; if (size > 2 * 1024 * 1024) { await reader.cancel(); throw Error(); }
                chunks.push(next.value);
            }
        } finally { reader.releaseLock(); }
        const bytes = new Uint8Array(size); let offset = 0;
        for (const chunk of chunks) { bytes.set(chunk, offset); offset += chunk.byteLength; }
        const value = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(bytes));
        if (captured !== epoch) throw Object.assign(Error(), { code: "view-changed" });
        if (!response.ok && path !== "state") throw Object.assign(Error(), { code: value.error?.code });
        return value;
    } catch (error) {
        // Fetch aborts can be DOMExceptions with a read-only numeric `code`.
        // Preserve our view fence without mutating browser-owned exceptions.
        throw Object.assign(Error(), { code: captured !== epoch ? "view-changed" :
            typeof error?.code === "string" ? error.code : "offline-or-uncertain" });
    } finally { clearTimeout(timeout); requests.delete(controller); }
}
function choices(id, people, context) {
    const value = $(id), signature = JSON.stringify([context, people]); if (value.dataset.people === signature) return;
    const initialized = value.dataset.context === context && value.dataset.initialized === "true";
    const selected = new Set([...value.querySelectorAll("input:checked")].map(input => input.value));
    value.replaceChildren(); value.dataset.people = signature; value.dataset.context = context;
    value.dataset.initialized = String(initialized || people.length > 0);
    for (const [index, person] of people.entries()) {
        const label = node("label"), input = node("input"); input.type = "checkbox"; input.value = person.role;
        input.checked = initialized ? selected.has(person.role) : index === 0;
        label.append(input, document.createTextNode(person.label)); value.append(label);
    }
}
function contactChoices() {
    choices("create-contacts", contacts, actor);
    const present = new Set(current?.participants.map(value => value.role) ?? []);
    for (const id of ["message-contacts", "invite-contacts"]) choices(id, contacts.filter(person => present.has(person.role)), actor + "/" + (selectedId ?? ""));
}
const selected = id => [...$(id).querySelectorAll("input:checked")].map(input => input.value);
function progress(values) {
    const list = $("operations"), signature = JSON.stringify(values);
    if (list.dataset.values !== signature) {
        list.dataset.values = signature; list.replaceChildren();
        for (const value of values) {
            const state = value.submission === "refused" ? "Not accepted" : value.state ??
                (value.submission === "prepared" ? "Saved, awaiting submission" : "Outcome uncertain");
            const item = node("li"); item.append(node("strong", label[value.command] ?? "Action"), document.createTextNode(" · " + state));
            if (value.needsRecovery || value.submission === "prepared") item.append(recoveryButton(
                value.submission === "prepared" ? "Submit saved action" : "Recover original", () => recover(value.operationId)));
            list.append(item);
        }
    }
    renderPending(); controls();
}
function renderPending() {
    const recovery = $("pending"); recovery.replaceChildren();
    if (pending) {
        recovery.append(node("p", "An original action needs observation. Recover it before starting another."), recoveryButton("Recover original action", recoverPending));
        if (pending.operationId === null) recovery.append(recoveryButton("Discard unsent preparation", () => { savePending(null); renderPending(); controls(); }));
    }
}
function actorSelection() {
    for (const input of $("actor").querySelectorAll("input[name=actor]")) input.checked = input.value === actor;
}
async function state(append = false) {
    const value = await api("state", append && nextConversations ? { cursor: nextConversations } : {});
    if (typeof value.actor !== "string" || !Array.isArray(value.roles)) { clearView(); problem(value.error ?? {}); return; }
    if (actor !== value.actor) { await stopMedia(); stopPreview(); selectedId = null; clearView(); actor = value.actor; readPending(); }
    const roles = JSON.stringify(value.roles), selector = $("actor-choices");
    if (selector.dataset.roles !== roles) {
        selector.dataset.roles = roles; selector.replaceChildren(...(value.roles ?? []).map(role => {
            const label = node("label"), input = node("input");
            input.type = "radio"; input.name = "actor"; input.value = role.role;
            label.append(input, document.createTextNode(role.label)); return label;
        }));
    }
    actorSelection(); contacts = value.contacts ?? []; assistant = value.assistant ?? assistant; progress(value.operations ?? []); contactChoices();
    if (value.error) { clearView(); problem(value.error); return; }
    const conversationList = $("conversations"), signature = JSON.stringify(value.conversations ?? []);
    if (!append && conversationList.dataset.page !== signature) conversationList.replaceChildren();
    if (!append) conversationList.dataset.page = signature;
    for (const conversation of value.conversations ?? []) {
        if ([...$("conversations").children].some(item => item.dataset.conversation === conversation.id)) continue;
        const item = node("li"); item.dataset.conversation = conversation.id;
        const select = button("Conversation " + ($("conversations").children.length + 1) + (conversation.closed ? " · closed" : ""), async () => {
            if (working || switching) return;
            if (selectedId !== conversation.id) $("message").value = "";
            await stopMedia(); retire(); stopPreview(); selectedId = conversation.id; historyCursor = null; clearView(); await view();
        });
        select.setAttribute("aria-current", String(conversation.id === selectedId)); item.append(select); $("conversations").append(item);
    }
    for (const item of conversationList.children) item.firstElementChild?.setAttribute("aria-current", String(item.dataset.conversation === selectedId));
    nextConversations = value.cursor; $("more-conversations").hidden = !nextConversations;
    const support = browserCaptureSupport(); $("microphone").disabled = !support.microphone; $("camera").disabled = !support.camera;
    $("media-capability").textContent = "Control connected through " + value.capabilities.transport.toUpperCase() + ". Microphone " +
        (support.microphone ? "available" : "unavailable") + "; camera " + (support.camera ? "available" : "unavailable") + ".";
    notice(assistant.mode === "vapi" ? "Connected · The assistant is LIVE at a voice provider and calls to it are billed. The other people are local and synthetic."
        : assistant.mode === "vapi-loopback" ? "Connected · A loopback stand-in answers for the provider. Nothing here is a live assistant."
        : "Connected · Local synthetic participants. Outcomes below are last observed states.");
    if (assistant.mode === "vapi") { document.querySelector(".fixture").textContent = "Live assistant · billed calls";
        document.querySelector("footer").textContent = "The assistant's voice and answers come from a provider through Connect. This app itself calls no provider."; }
}
async function view() {
    if (!selectedId) return;
    try {
        const value = await api("view", { conversationId: selectedId, ...(historyCursor ? { cursor: historyCursor } : {}) });
        if (media && !media.closed) {
            const state = value.sessions.find(s => s.id === media.binding?.sessionId)?.state;
            $("media-status").dataset.sessionState = ["inviting", "accepted", "ready", "active", "ending", "ended", "failed", "cancelled", "rejected"].includes(state) ? state : "missing-or-unsupported";
            if (!hasLiveMediaBinding(value, media.binding)) await stopMedia("app-media-view-changed");
        } else if (value.sessions.some(session => session.id === media?.binding?.sessionId && session.device?.step === "switched")) {
            // Connect ends the old device's media at the switch. That is no lost connection.
            await stopMedia();
        }
        const signature = JSON.stringify([value.phone, value.conversation, value.participants, value.messages, value.sessions, value.connections, value.historyCursor, assistant]);
        if (current?.signature === signature) return;
        current = { ...value, signature }; contactChoices(); const cid = value.conversation.id;
        $("conversation-title").textContent = value.conversation.closed ? "Closed conversation" : "Conversation";
        $("participants").textContent = value.participants.map(person => person.label).join(" · ");
        $("timeline").replaceChildren(...value.messages.map(message => {
            const item = node("li"); item.append(node("strong", message.from + (message.to?.length ? " to " + message.to.map(person => person.label).join(", ") : "")), document.createTextNode(message.text));
            const ways = message.deliveries === null ? ["Whether this message arrived could not be read."] : (message.deliveries ?? []).map(delivery).filter(Boolean);
            for (const text of ways) item.append(node("p", text));
            if (!value.conversation.closed && !message.files?.length) item.append(button("Quote in a message", () => { mention(message); $("message").focus(); }));
            for (const file of message.files ?? []) item.append(button("Open file · " + size(file.size), () => openFile(cid, file.id)));
            return item;
        }));
        nextHistory = value.historyCursor; $("more-messages").hidden = !nextHistory;
        $("sessions").replaceChildren(...value.sessions.map(session => {
            const item = node("li"); item.append(node("strong", session.media.join(" + ") || "Session"), document.createTextNode(" · " + session.state));
            if (interrupted(session)) item.append(node("span", "Interrupted: your device is no longer in this call and nobody else's is shown. End it, or join again."));
            for (const person of session.people ?? []) item.append(node("span", person.label + ": " + presence(person, session)));
            const action = type => mutate({ type, conversationId: cid, sessionId: session.id });
            if (session.appearance === "invited") item.append(button("Accept", () => action("session.accept"), true), button("Decline", () => action("session.reject"), true));
            if (sessionAllowsMedia(session.state) && session.appearance === "present" && session.media.includes("audio") &&
                !value.connections.some(v => v.sessionId === session.id && v.state !== "retired")) {
                const join = medium => mutate({ type: "connection.offer", conversationId: cid, sessionId: session.id, medium });
                item.append(button("Join audio", () => join("voice"), true));
                if (session.media.includes("video")) item.append(button("Join audio and video", () => join("voice+video"), true));
            }
            if (!["ended", "failed", "cancelled", "rejected"].includes(session.state)) item.append(button("End session", () => action("session.end"), true));
            return item;
        }));
        $("connections").replaceChildren(...value.connections.map(connection => {
            const move = value.sessions.find(session => session.id === connection.sessionId)?.device, onPhone = move?.step === "switched" && move.connectionId === connection.id;
            const item = node("li", (onPhone ? "Your phone · " : "Connection · ") + connection.state);
            if (onPhone && ["ready", "active"].includes(connection.state)) {
                // The phone has the call. No page can take the microphone back into it.
                item.append(node("p", "You are speaking on your phone. This page neither sends nor plays anything in this call."),
                    node("p", "To come back to this device, hang up on your phone and then press Join audio."));
            } else if (["ready", "active"].includes(connection.state)) {
                const binding = { conversationId: cid, sessionId: connection.sessionId, connectionId: connection.id };
                item.append(button("Start microphone", () => startMedia(binding, false), true));
                if (connection.media?.includes("video")) item.append(button("Start microphone and camera", () => startMedia(binding, true), true));
                for (const [text, action] of [["Mute", "mute"], ["Unmute", "unmute"], ["Hold", "hold"], ["Resume", "resume"]])
                    item.append(button(text, () => mutate({ type: "connection.update", conversationId: cid, sessionId: connection.sessionId, connectionId: connection.id, action }), true));
                for (const peer of connection.peers ?? []) {
                    item.append(button("Listen to " + peer.label, () => mutate({ type: "stream.subscribe", conversationId: cid, sessionId: connection.sessionId, connectionId: connection.id, peer: peer.role, medium: "audio" }), true));
                    if (connection.media?.includes("video")) item.append(button("Watch " + peer.label, () => mutate({ type: "stream.subscribe", ...binding, peer: peer.role, medium: "video" }), true));
                }
                item.append(button("Stop listening", () => mutate({ type: "stream.unsubscribe", ...binding, medium: "audio" }), true));
                if (connection.media?.includes("video")) item.append(button("Stop watching", () => mutate({ type: "stream.unsubscribe", ...binding, medium: "video" }), true));
                if (value.phone && connection.peers?.length) for (const part of phoneStep(connection, move)) item.append(part);
                // Connect shows somebody who took a call over no browser that was in it before, and a change must name the device that stays.
                else if (value.phone && value.sessions.some(session => session.id === connection.sessionId && session.consultation?.step === "handed-over"))
                    item.append(node("p", "Connect does not show you the other person's device, so this call cannot continue on your phone."));
                item.append(button("End connection", () => mutate({ type: "connection.end", conversationId: cid, sessionId: connection.sessionId, connectionId: connection.id }), true));
            }
            return item;
        })); renderPeople(); renderAssistant(); renderTakeover(); controls();
    } catch (error) { if (error.code !== "view-changed") clearView(); throw error; }
}
/** A message quotes another one only because its writer chose to. Everybody in
 * its audience then reads the quoted words. */
function mention(message) {
    about = message; $("about").hidden = !message; $("about").replaceChildren();
    if (message) $("about").append(document.createTextNode("Quotes " + message.from + ": “" + message.text.slice(0, 120) + (message.text.length > 120 ? "…" : "") + "” "), button("Don't quote it", () => mention(null)));
}
/** A text message can be on its way, arrive or fail. None of it is a reply. */
const delivery = value => value.channel !== "provider" ? null : "Text message to " + value.label + ": " + ({ queued: "waiting to be sent",
    accepted: "handed to the phone company, no delivery report yet", delivered: "delivered to the phone", read: "read on the phone", failed: "not delivered" }[value.state] ??
    "uncertain whether it was sent; it is not sent again");
const size = bytes => bytes < 1024 ? bytes + " B" : (bytes / 1024).toFixed(1) + " KB";
/** The current device keeps the call until Connect has switched it. */
function phoneStep(connection, move) {
    const ids = { conversationId: current.conversation.id, sessionId: connection.sessionId }, from = move?.from === connection.id ? move : null;
    if (from?.step === "calling") return [node("p", "Your phone is being called. Answer it and press the key you agreed on. Until the call has switched you go on speaking here."),
        button("Stay on this device", () => mutate({ type: "device.phone.cancel", ...ids, operationId: from.operationId }), true)];
    const before = { "not-switched": "The call did not switch to your phone: nobody confirmed there in time, or Connect refused. You are still speaking here.",
        cancelled: "You stayed on this device. Your phone is no longer called.",
        // Connect does not claim to know how the attempt ended, so neither does the page.
        uncertain: "The call has not switched, and how the call to your phone ended is uncertain. You are still speaking here. Your phone is not called again unless you ask." }[from?.step];
    // Connect moves only a call between two to a phone, and would refuse after the phone was answered.
    if (connection.peers.length > 1) return [...(before ? [node("p", before)] : []),
        node("p", "Only a call between two can continue on your phone. The assistant counts as well.")];
    return [...(before ? [node("p", before)] : []), button("Continue on my phone", () => mutate({ type: "device.phone", ...ids, connectionId: connection.id }), true)];
}
/** Invited, joined and audible are separate facts and are never merged. */
const presence = (person, session) => person.appearance === "invited" ? "invited, no answer yet" :
    // Connect shows devices only to people who were in the call when these
    // joined it. In a running call an unseen device is therefore not claimed missing.
    session.state === "rejected" ? "declined" :
    person.appearance === "present" ? (person.soundReady ? "joined, sound ready" : session.state === "active" ? "joined" : "joined, no sound yet") : person.appearance;
async function sendFile() {
    const file = $("file").files[0];
    if (!file || !file.size || file.size > 32768) { problem({ code: "app-file-size" }); return; }
    const bytes = new Uint8Array(await file.arrayBuffer());
    await mutate({ type: "file.send", conversationId: selectedId, recipients: selected("message-contacts"),
        file: { name: file.name, mediaType: /^[a-z0-9.+-]+\/[a-z0-9.+-]+$/.test(file.type) ? file.type : "application/octet-stream",
            base64: btoa(Array.from(bytes, byte => String.fromCharCode(byte)).join("")) } });
    if (!pending) $("file").value = "";
}
async function openFile(conversationId, fileId) {
    const file = await api("file", { conversationId, fileId });
    // Always a download: a received file is never displayed as part of this page.
    const url = URL.createObjectURL(new Blob([Uint8Array.from(atob(file.base64), c => c.charCodeAt(0))], { type: "application/octet-stream" }));
    const link = node("a"); link.href = url; link.download = file.name; link.click();
    setTimeout(() => URL.revokeObjectURL(url), 1000);
}
/** Connect keeps a call open when every device in it is gone, for example after
 * a restart. The page then must not suggest that somebody is still listening.
 * A private talk has a device of its own, whose end says nothing about the call:
 * only after taking it over is the owner's device in the call itself. */
const interrupted = session => (!session.consultation || session.consultation.step === "handed-over") && ["accepted", "ready", "active"].includes(session.state) && session.appearance === "present" &&
    !(session.people ?? []).some(person => person.soundReady) && current.connections.some(value => value.sessionId === session.id) &&
    current.connections.every(value => value.sessionId !== session.id || value.state === "retired");
const over = session => ["ended", "failed", "cancelled", "rejected"].includes(session.state);
/** One next step at a time, always read from the current conversation. */
function renderAssistant() {
    const panel = $("assistant-voice"), person = current?.participants.find(value => value.role === "assistant");
    panel.hidden = actor !== "owner" || !person || current.conversation.closed; if (panel.hidden) return;
    const cid = current.conversation.id, calls = current.sessions.filter(session => session.media.includes("audio") &&
        session.people?.length === 1 && session.people[0].role === "assistant");
    const call = calls.find(session => !over(session)), last = calls.at(-1), actions = $("assistant-actions"), messages = $("assistant-messages");
    actions.replaceChildren(); $("assistant-context").hidden = Boolean(call);
    // The owner's own messages to the assistant are offered; none is preselected.
    const offered = current.messages.filter(message => message.role === "owner" && message.to?.some(person => person.role === "assistant"));
    const signature = JSON.stringify([cid, offered.map(message => message.id)]);
    if (messages.dataset.messages !== signature) {
        const chosen = new Set(selected("assistant-messages")); messages.dataset.messages = signature;
        messages.replaceChildren(...offered.map(message => {
            const label = node("label"), input = node("input"); input.type = "checkbox"; input.value = message.id; input.checked = chosen.has(message.id);
            label.append(input, document.createTextNode(message.text.slice(0, 80))); return label;
        }));
        if (!offered.length) messages.append(node("p", "Send the assistant a message first if it should know something."));
    }
    const say = text => { if ($("assistant-status").textContent !== text) $("assistant-status").textContent = text; };
    if (!call) {
        const before = last ? (last.state === "ended" ? "The last call ended. " : last.state === "cancelled" ? "The last call was cancelled. " : "The assistant did not take the last call (" + last.state + "). ") : "";
        say(assistant.voice ? before + "Voice runs through this local app; choose what the assistant may use, then call." :
            before + "No voice assistant is set up here. You can still send messages, or answer as the assistant yourself.");
        actions.append(button("Call the assistant", () => mutate({ type: "session.invite", conversationId: cid, recipients: ["assistant"],
            medium: "voice", context: selected("assistant-messages") }), true));
        return;
    }
    const peer = call.people.find(value => value.role === "assistant"), own = current.connections.find(value => value.sessionId === call.id && value.state !== "retired");
    const hangUp = () => button(peer.appearance === "invited" ? "Cancel call" : "End call",
        () => mutate({ type: peer.appearance === "invited" ? "session.cancel" : "session.end", conversationId: cid, sessionId: call.id }), true);
    if (interrupted(call)) say("This call was interrupted. No sound is running in it.");
    else if (peer.appearance === "invited") say(assistant.voice ? "Calling the assistant. No answer yet." : "Calling. No voice assistant is set up here, so nobody may answer.");
    else if (!own) {
        say("The assistant answered. Join to talk; your microphone stays off until you start it.");
        actions.append(button("Join with audio", () => mutate({ type: "connection.offer", conversationId: cid, sessionId: call.id, medium: "voice" }), true));
    } else if (!["ready", "active"].includes(own.state)) say("Connecting your audio…");
    else {
        say(peer.soundReady ? "The assistant's sound is ready." : "You are connected. The assistant's sound is not ready yet.");
        const binding = { conversationId: cid, sessionId: call.id, connectionId: own.id };
        if (peer.soundReady) actions.append(button("Hear the assistant", () => mutate({ type: "stream.subscribe", ...binding, peer: "assistant", medium: "audio" }), true));
        actions.append(button("Talk to the assistant", () => startMedia(binding, false), true));
    }
    actions.append(hangUp());
}
/** People this conversation could still include. They see nothing before that. */
function renderPeople() {
    const present = new Set(current.participants.map(person => person.role));
    $("add-people").replaceChildren(...(current.conversation.closed || actor !== "owner" ? [] : contacts.filter(person => !present.has(person.role)))
        .map(person => button("Add " + person.label, () => mutate({ type: "conversation.participant.add", conversationId: selectedId, recipients: [person.role] }), true)));
}
/** The assistant acts with its own access. The page only asks it to. */
async function askAssistant(action) {
    if (working || switching || pending || storageBlocked) return; working = true; controls();
    try {
        const value = await api("assistant", { key: "ui_" + crypto.randomUUID(), action });
        await state(); await view(); if (value.error) problem(value.error);
    } finally { working = false; controls(); }
}
const stopped = state => ["failed", "cancelled", "refused"].includes(state);
/** Asked, connected, switched and handed over are told apart as they happen. */
function renderTakeover() {
    const say = text => { if ($("takeover-status").textContent !== text) $("takeover-status").textContent = text; };
    const panel = $("takeover"), cid = current.conversation.id, callable = current.participants.filter(person => ["booker", "organizer"].includes(person.role));
    const call = current.sessions.find(session => !over(session) && session.media.includes("audio") && ["invited", "present"].includes(session.appearance) &&
        session.people.some(person => person.role === "assistant") && session.people.length > 1);
    panel.hidden = actor !== "owner" || !assistant.voice || current.conversation.closed || !current.participants.some(person => person.role === "assistant") ||
        !(call || callable.length); if (panel.hidden) return;
    const waiting = !call && assistant.waiting?.find(value => value.conversationId === cid);
    if (waiting) {
        say("The assistant is calling. Nobody has answered yet, and it will tell you here what came of it.");
        $("takeover-consent").hidden = true; $("takeover-actions").replaceChildren(button("Stop calling", () => askAssistant({ type: "session.cancel", conversationId: cid, sessionId: waiting.sessionId }), true));
        return;
    }
    if (!call || call.appearance === "invited") {
        const others = call?.people.filter(person => person.role !== "assistant").map(person => person.label).join(" and ");
        say(call ? "The assistant is speaking with " + others + " and asks you to follow the call. You hear nothing until you speak to it in private." :
            "The assistant can call somebody for you. You can speak to it in private during the call and take over.");
        $("takeover-consent").hidden = true; $("takeover-agreed").checked = false;
        $("takeover-actions").replaceChildren(...(call ? [button("Follow this call", () => mutate({ type: "session.accept", conversationId: cid, sessionId: call.id }), true)] :
            callable.map(person => button("Ask the assistant to call " + person.label, () => askAssistant({ type: "session.invite", conversationId: cid,
                recipients: [person.role], medium: "voice" }), true))));
        return;
    }
    if (interrupted(call)) {
        say("This call was interrupted. No sound is running in it, whoever had it last.");
        $("takeover-consent").hidden = true; $("takeover-actions").replaceChildren(button("End this call", () => mutate({ type: "session.end", conversationId: cid, sessionId: call.id }), true));
        return;
    }
    const talk = call.consultation, other = call.people.find(person => person.role === talk?.retained) ??
        call.people.find(person => person.role !== "assistant"), agent = call.people.find(person => person.role === "assistant");
    const name = other.label, actions = [], ids = { conversationId: cid, sessionId: call.id };
    const next = (type, more = {}) => ({ type, ...ids, operationId: talk.operationId, ...more });
    const own = talk?.connectionId && current.connections.find(value => value.id === talk.connectionId && ["ready", "active"].includes(value.state));
    const microphone = () => { if (own) actions.push(button("Use my microphone", () => startMedia({ ...ids, connectionId: own.id }, false), true)); };
    let text;
    switch (talk?.step) {
        case "asked": text = "The assistant is ready to speak to you in private. " + name + " stays in the call until you have joined.";
            actions.push(button("Join in private", () => mutate(next("consultation.join")), true),
                button("Not now", () => askAssistant(next("consultation.cancel")), true)); break;
        case "joining": text = "Your device is connecting. Nobody has been switched yet."; break;
        case "private":
            // A move that did not happen leaves everybody where they were.
            text = (stopped(talk.states.handoff) ? "The call was not handed to you. " : stopped(talk.states.return) ? "The assistant could not take the call back. " : "") +
                "You and the assistant are speaking in private. " + name + " is on hold and hears neither of you."; microphone();
            for (const [label, outgoing] of [["Take over, assistant keeps listening", "observe"], ["Take over, assistant leaves", "leave"]])
                actions.push(button(label, () => $("takeover-agreed").checked ? askAssistant(next("session.handoff", { outgoing, consent: true })) : problem({ code: "app-consent-required" }), true));
            actions.push(button("Give the call back to the assistant", () => askAssistant(next("session.consult.return")), true)); break;
        case "handing-over": text = "The call is being handed to you. It is yours once this says so."; break;
        case "returning": text = "The assistant is taking the call back. You can stop talking."; break;
        case "handed-over": text = "You are now speaking with " + name + "."; microphone(); break;
        default: {
            const before = talk?.step === "returned" ? "The assistant has the call back. " : talk?.step === "ended" ? "The last private talk ended and the call went on without you. " : "";
            // Only a call in which people have been heard can change hands.
            const ready = [agent, other].every(person => person.appearance === "present") && call.state === "active";
            text = before + (ready ? "The assistant is speaking with " + name + "." : "This needs the assistant and " + name + " to be heard in the call first.");
            if (ready) actions.push(button("Speak privately with the assistant", () => askAssistant({ type: "session.consult", ...ids, with: "owner", retain: other.role }), true));
        }
    }
    say(text);
    $("takeover-consent").hidden = talk?.step !== "private"; if (talk?.step !== "private") $("takeover-agreed").checked = false;
    $("takeover-actions").replaceChildren(...actions);
}
const settled = value => value.operation?.submission === "refused" || ["failed", "cancelled"].includes(value.operation?.state) ||
    (value.operation?.state === "completed" && value.result !== null);
async function mutate(action) {
    if (working || switching || pending || storageBlocked) return; working = true; controls();
    try {
        // Stop local capture/render before a control can change its binding.
        if (action.type.startsWith("connection.") || action.type.startsWith("stream.") || ["session.end", "consultation.join"].includes(action.type)) await stopMedia();
        savePending({ key: "ui_" + crypto.randomUUID(), operationId: null });
        const prepared = await api("prepare", { key: pending.key, action });
        savePending({ ...pending, operationId: prepared.operation.operationId });
        const value = await api("submit", { operationId: pending.operationId });
        // A call to a phone stays open for a while. Its state is part of the view.
        if (settled(value) || (action.type === "device.phone" && value.operation?.submission === "observed" && value.operation.state !== "unknown")) savePending(null);
        if (value.result?.messageId && action.type === "message.send" && $("message").value === action.text) $("message").value = "";
        if (value.result?.conversationId) selectedId = value.result.conversationId;
        await state(); await view(); if (value.error) problem(value.error);
    } catch (error) { problem(error); } finally { working = false; controls(); }
}
async function recoverPending() {
    if (!pending || working || switching) return;
    if (!pending.operationId) {
        const value = await api("lookup", { key: pending.key });
        if (!value.operation) { notice("Preparation is still unobserved. No submission was issued by this page.", true); return; }
        savePending({ ...pending, operationId: value.operation.operationId });
    }
    await recover(pending.operationId);
}
async function recover(operationId) {
    if (working || switching) return; working = true; controls();
    try {
        const value = await api("recover", { operationId });
        if (settled(value) && pending?.operationId === operationId) savePending(null);
        if (value.result?.conversationId) selectedId = value.result.conversationId;
        await state(); await view(); if (value.error) problem(value.error);
    } finally { working = false; controls(); }
}
async function stopMedia(reason = "stopped") {
    const old = media; if (!old) return;
    media = null; controls();
    await old.stop(reason);
    if (!media) {
        $("media-status").textContent = "Media stopped. No device is active.";
        $("media-status").dataset.state = "stopped";
        $("media-status").dataset.metrics = JSON.stringify(old.diagnostics);
    }
}
async function startMedia(binding, video) {
    if (working || switching || networkNeedsReconnect || pending || storageBlocked) return;
    working = true; controls(); stopPreview();
    try {
        await stopMedia();
        const next = new BrowserAppMedia({ onState: (state, metrics) => {
            if (media !== next) return;
            $("media-status").dataset.state = state;
            $("media-status").dataset.metrics = JSON.stringify(metrics);
            $("media-status").textContent = state === "active" ? "Microphone shared" + (video ? " with camera" : "") + ". " +
                (metrics.playedAudioFrames ? "Incoming audio playing." : "Waiting for incoming audio.") :
                state === "permission" ? "Waiting for microphone" + (video ? " and camera" : "") + " permission…" :
                state === "starting" ? "Starting media…" : explanations[state] ?? "Media stopped. No device is active.";
        } });
        media = next; controls();
        await next.start(binding, { video, preview: $("preview"), remote: $("remote-video") });
    } catch (error) { problem(error); }
    finally { working = false; controls(); }
}
function stopPreview() {
    captureEpoch++; for (const stream of previews) for (const track of stream.getTracks()) track.stop();
    previews.clear(); $("preview").srcObject = null;
}
async function preview(kind) {
    await stopMedia(); stopPreview(); const captured = captureEpoch; let expired = false;
    $("permission").textContent = "Waiting for " + kind + " permission…";
    const timeout = setTimeout(() => { expired = true; if (captured === captureEpoch) $("permission").textContent = "Permission is still pending. No device is active."; }, 8000);
    try {
        // Honor an existing browser denial before requesting hardware,
        // including on hosts without capture devices.
        let denied = false;
        try { denied = (await navigator.permissions?.query({ name: kind }))?.state === "denied"; } catch { /* This browser may not expose device permission queries. */ }
        if (expired || captured !== captureEpoch) return;
        if (denied) { $("permission").textContent = kind + " permission denied. You can continue with text."; return; }
        const stream = await navigator.mediaDevices.getUserMedia(kind === "microphone" ? { audio: true } : { video: true });
        if (expired || captured !== captureEpoch) { for (const track of stream.getTracks()) track.stop(); return; }
        previews.add(stream); if (kind === "camera") $("preview").srcObject = stream;
        $("permission").textContent = "Local " + kind + " preview active.";
    } catch (error) { if (captured === captureEpoch) $("permission").textContent = error.name === "NotAllowedError" ?
        kind + " permission denied. You can continue with text." : kind + " unavailable. Check browser device settings.";
    } finally { clearTimeout(timeout); }
}
$("actor").addEventListener("change", async event => {
    if (!(event.target instanceof HTMLInputElement) || event.target.name !== "actor") return;
    if (working || switching) { actorSelection(); return; }
    const requested = event.target.value, restoreFocus = document.activeElement === event.target;
    switching = true;
    retire(); await stopMedia(); stopPreview(); selectedId = null; historyCursor = null; contacts = []; $("message").value = "";
    $("conversations").replaceChildren(); delete $("conversations").dataset.page;
    clearView(); contactChoices();
    try { const value = await api("actor", { role: requested }); actor = value.actor; readPending(); await state(); }
    catch (error) { problem(error); } finally {
        switching = false; actorSelection(); controls();
        // A disabled fieldset can move focus to the page while access refreshes.
        // Return it to the selected participant unless the user moved elsewhere.
        if (restoreFocus && document.activeElement === document.body) $("actor").querySelector("input:checked")?.focus();
    }
});
$("create-form").addEventListener("submit", event => { event.preventDefault(); mutate({ type: "conversation.create", recipients: selected("create-contacts") }); });
$("message-form").addEventListener("submit", async event => { event.preventDefault(); const quoted = about?.id;
    await mutate({ type: "message.send", conversationId: selectedId, recipients: selected("message-contacts"), text: $("message").value, ...(quoted ? { about: quoted } : {}) });
    if (!pending && !$("message").value && about?.id === quoted) mention(null); });
$("send-file").addEventListener("click", () => sendFile().catch(problem));
$("invite-form").addEventListener("submit", event => { event.preventDefault(); mutate({ type: "session.invite", conversationId: selectedId, recipients: selected("invite-contacts"), medium: $("medium").value }); });
$("reconnect").addEventListener("click", async () => {
    if (working || switching) return; working = true; retire(); await stopMedia(); stopPreview(); controls();
    notice("Reconnecting. Reading current access and original outcomes…");
    try { await api("reconnect"); networkNeedsReconnect = false; await state(); await view(); }
    catch (error) { networkNeedsReconnect = true; clearView(); problem(error); } finally { working = false; controls(); }
});
$("refresh").addEventListener("click", async () => { historyCursor = null; try { await state(); await view(); } catch (error) { problem(error); } });
$("more-conversations").addEventListener("click", () => state(true).catch(problem));
$("more-messages").addEventListener("click", () => { historyCursor = nextHistory; view().catch(problem); });
$("microphone").addEventListener("click", () => preview("microphone")); $("camera").addEventListener("click", () => preview("camera"));
$("stop-media").addEventListener("click", () => { void stopMedia().catch(problem); });
$("stop-preview").addEventListener("click", () => { stopPreview(); $("permission").textContent = "Local preview stopped."; });
window.addEventListener("offline", () => { networkNeedsReconnect = true; retire(); void stopMedia(); stopPreview(); clearView(); renderPending(); notice("Offline. Saved actions remain available for original-ID recovery.", true); });
window.addEventListener("online", () => { controls(); notice("Network available. Reconnect to refresh current access and outcomes."); });
window.addEventListener("pagehide", () => { clearTimeout(timer); retire(); void stopMedia(); stopPreview(); });
document.addEventListener("visibilitychange", () => { if (document.visibilityState === "hidden") { void stopMedia(); stopPreview(); } });
async function tick() {
    if (!working && !switching && !networkNeedsReconnect && navigator.onLine !== false && document.visibilityState !== "hidden") try { await state(); await view(); } catch (error) { problem(error); }
    timer = setTimeout(tick, 5000);
}
readPending(); controls(); await tick();
