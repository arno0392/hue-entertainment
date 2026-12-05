/**
 * Runs the real Zigbee2MQTT extension (arno0392/zigbee2mqtt-hue-entertainment) against a fake
 * Zigbee2MQTT, for tests/test_zigbee2mqtt_extension.py.
 *
 * Usage: node harness.mjs <extension.mjs> <zstack|generic>
 *
 * The extension is loaded from a copy listening on 127.0.0.1 and a free port. Prints
 * `{"ready": <port>}` once it listens, then one JSON line per frame the adapter was asked to
 * send (`{"sent": {...}}`). Reads one JSON command per line on stdin:
 *   {"zcl": {"nwk": 4660, "cluster": 64513, "data": "<hex>", "lqi": 200}}  a frame from a light
 *   {"announce": "0x0017880108d2375c"}                                      a device announce
 *   {"fail": true}                                                          next sends fail
 */

import { EventEmitter } from "node:events";
import { mkdtempSync, readFileSync, writeFileSync } from "node:fs";
import net from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import readline from "node:readline";
import { pathToFileURL } from "node:url";

const [extensionPath, mode] = process.argv.slice(2);

const DEVICES = [
    { ieeeAddr: "0x00124b0000000000", networkAddress: 0x0000, type: "Coordinator", manufacturerName: "", modelID: "", eps: {} },
    { ieeeAddr: "0x0017880108d2375c", networkAddress: 0x1234, type: "Router", manufacturerName: "Signify Netherlands B.V.", modelID: "LST002", name: "Strip", eps: { 11: [0x0006, 0xfc01] } },
    { ieeeAddr: "0x0017880100aabbcc", networkAddress: 0x2345, type: "Router", manufacturerName: "Philips", modelID: "LWB010", name: "White", eps: { 11: [0x0006] } },
    { ieeeAddr: "0x84fd27fffe000001", networkAddress: 0x3456, type: "Router", manufacturerName: "IKEA of Sweden", modelID: "LED1836G9", name: "Ikea", eps: { 1: [0x0006] } },
].map((d) => ({ ...d, getEndpoint: (id) => (d.eps[id] ? { inputClusters: d.eps[id] } : undefined) }));

let failSends = false;
const emit = (obj) => process.stdout.write(`${JSON.stringify(obj)}\n`);

class FakeController extends EventEmitter {
    getDevicesIterator() {
        return DEVICES[Symbol.iterator]();
    }
    getDeviceByNetworkAddress(nwk) {
        return DEVICES.find((d) => d.networkAddress === nwk);
    }
    getDeviceByIeeeAddr(ieee) {
        return DEVICES.find((d) => d.ieeeAddr === ieee);
    }
}

class FakeZnp {
    constructor() {
        this.waiters = [];
        this.nextId = 1;
    }
    waitFor(type, subsystem, command, target, transid) {
        let resolve;
        const promise = new Promise((r) => (resolve = r));
        const waiter = { ID: this.nextId++, transid, resolve, cancel: () => {}, start: () => ({ promise }) };
        this.waiters.push(waiter);
        return waiter;
    }
    async request(subsystem, command, payload, waiterId) {
        emit({ sent: { path: "zstack", nwk: payload.dstaddr, endpoint: payload.destendpoint, cluster: payload.clusterid, ack: payload.options === 0x10, data: Buffer.from(payload.data).toString("hex") } });
        const waiter = this.waiters.find((w) => w.ID === waiterId);
        setImmediate(() => waiter.resolve({ payload: { status: failSends ? 0xe9 : 0, transid: waiter.transid } }));
    }
}

class FakeAdapter extends EventEmitter {
    constructor(zstack) {
        super();
        if (zstack) {
            this.znp = new FakeZnp();
            this.transaction = 0;
            this.nextTransactionID = () => (this.transaction = (this.transaction % 255) + 1);
        }
    }
    async sendZclFrameToEndpoint(ieee, nwk, endpoint, frame) {
        emit({ sent: { path: "generic", nwk, endpoint, cluster: frame.cluster.ID, ack: true, data: Buffer.from(frame.toBuffer()).toString("hex") } });
        if (failSends) throw new Error("no ack");
    }
}

const controller = new FakeController();
controller.adapter = new FakeAdapter(mode === "zstack");
const zigbee = {
    zhController: controller,
    resolveEntity: (ieee) => {
        const device = DEVICES.find((d) => d.ieeeAddr === ieee);
        return device?.name ? { name: device.name } : undefined;
    },
};
const logger = Object.fromEntries(["debug", "info", "warning", "error"].map((level) => [level, (msg) => process.stderr.write(`${level}: ${msg}\n`)]));

const port = await new Promise((resolve) => {
    const probe = net.createServer().listen(0, "127.0.0.1", () => {
        const { port: free } = probe.address();
        probe.close(() => resolve(free));
    });
});
// The copy only changes the listen address; it resolves "ws" from the working directory.
const source = readFileSync(extensionPath, "utf8")
    .replace(/^const PORT = \d+;/m, `const PORT = ${port};`)
    .replace(/^const HOST = "[^"]*";/m, 'const HOST = "127.0.0.1";');
const copy = path.join(mkdtempSync(path.join(tmpdir(), "hue-z2m-")), "extension.mjs");
writeFileSync(copy, source);
const { default: Extension } = await import(pathToFileURL(copy).href);
const extension = new Extension(zigbee, undefined, undefined, undefined, undefined, undefined, undefined, undefined, undefined, logger);
await extension.start();
emit({ ready: port });

readline.createInterface({ input: process.stdin }).on("line", (line) => {
    const command = JSON.parse(line);
    if (command.fail !== undefined) failSends = command.fail;
    if (command.zcl) {
        const { nwk, cluster, data, lqi } = command.zcl;
        controller.adapter.emit("zclPayload", { address: nwk, clusterID: cluster, endpoint: 11, destinationEndpoint: 1, linkquality: lqi, data: Buffer.from(data, "hex"), wasBroadcast: false });
    }
    if (command.announce) controller.emit("deviceAnnounce", { device: controller.getDeviceByIeeeAddr(command.announce) });
}).on("close", async () => {
    await extension.stop();
    process.exit(0);
});
