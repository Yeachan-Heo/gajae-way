import RFB from "@novnc/novnc";

// The fragment is "<token>/<place>/<name>"; like the main page's, it never leaves this window.
const [token = "", place = "", name = ""] = location.hash.slice(1).split("/");
const get = (id) => document.getElementById(id);
const say = (message) => {
	get("status").textContent = message;
};
const back = () => location.replace(`/#${token}`);
async function call(action) {
	const response = await fetch(`/api/gajaes/${place}/${name}/${action}`, {
		method: "POST",
		headers: { "x-fleet-token": token, "content-type": "application/json" },
		body: "{}",
	});
	if (!response.ok) throw new Error((await response.json()).error);
}

let rfb;
let off = false;
function connect() {
	rfb = new RFB(get("screen"), `ws://${location.host}/screen/${place}/${name}?token=${token}`);
	rfb.background = "#f4f2ec";
	rfb.scaleViewport = true;
	rfb.resizeSession = true;
	rfb.addEventListener("connect", () => {
		say("");
		rfb?.focus();
	});
	rfb.addEventListener("disconnect", () => {
		say("연결이 끊겼어요.");
		rfb = undefined;
	});
}

get("name").textContent = name;
get("back").onclick = back;
get("off").onclick = async () => {
	off = true;
	rfb?.disconnect();
	await call("screen-stop").catch(() => undefined);
	back();
};
// Copying between this computer and the gajae is always an explicit act, never automatic.
get("paste").onclick = async () => {
	const text = await navigator.clipboard.readText().catch(() => "");
	if (!text || !rfb) return say(text ? "연결이 끊겼어요." : "클립보드를 읽지 못했어요.");
	rfb.clipboardPasteFrom(text);
	rfb.focus();
	rfb.sendKey(0xffe3, "ControlLeft", true);
	rfb.sendKey(0x76, "KeyV");
	rfb.sendKey(0xffe3, "ControlLeft", false);
};

say("화면을 준비하는 중… 처음에는 몇 분 걸려요.");
call("screen").then(
	() => {
		if (!off) connect();
	},
	(error) => {
		if (!off) say(`화면을 열지 못했어요. ${error.message}`);
	},
);
