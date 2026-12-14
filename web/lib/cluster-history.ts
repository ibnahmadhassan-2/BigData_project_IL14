import { randomUUID } from "node:crypto";
import { mkdir, readFile, rename, rm, writeFile } from "node:fs/promises";
import { join, resolve } from "node:path";
import type { ClusterNode, SparkFailover, TopologyEvent, TopologySnapshot } from "./topology";

type Member = Pick<ClusterNode, "id" | "name" | "role" | "status" | "unreachable">;
type Leader = Pick<ClusterNode, "id" | "name"> & { applicationId: string | null };
type Journal = { members: Member[]; leader: Leader | null; failover: SparkFailover | null; events: TopologyEvent[] };

// The tracker runs as a single server. Reads and atomic replacements are serialized above the poll cache.
let journal: Journal | null = null;
let saved = "";
let pending = Promise.resolve();

async function record(members: ClusterNode[], applicationId: string | null, at: string) {
  const directory = resolve(process.env.TRACKER_CLUSTER_STATE_DIR || ".data");
  const file = join(directory, "spark-cluster.json");
  if (!journal) {
    try {
      const raw = await readFile(file, "utf8");
      const prior = JSON.parse(raw) as Journal;
      if (!Array.isArray(prior.members) || !Array.isArray(prior.events)) throw new Error("Invalid Spark history");
      journal = prior;
      saved = raw;
    } catch {
      journal = { members: [], leader: null, failover: null, events: [] };
    }
  }

  const events: TopologyEvent[] = [];
  const previous = new Map(journal.members.map((node) => [node.id, node]));
  const observed = members.map(({ id, name, role, status, unreachable = false }): Member => ({ id, name, role, status, unreachable }));
  const append = (id: string, kind: string, message: string, severity: TopologyEvent["severity"]) =>
    events.push({ id: [id, kind, at].join("|"), component: id, at, message, severity });

  for (const node of observed) {
    const before = previous.get(node.id);
    if (before && (before.status !== node.status || before.unreachable !== node.unreachable)) {
      const label = node.role === "Master" || node.role === "Worker" ? node.name + " " + node.role : node.name;
      if (node.status === "Offline") append(node.id, "offline", label + " went offline", "failure");
      else if (node.unreachable) append(node.id, "unreachable", label + " became unreachable from the tracker", "info");
      else if (node.status === "Recovering") append(node.id, "recovering", label + " entered recovery", "info");
      else if ((before.status === "Offline" || before.unreachable) && node.status !== "Unknown") {
        append(node.id, "returned", label + (node.status === "Standby" ? " returned as standby" : " is responding again"), "recovery");
      }
    }
    // An inconclusive poll must not erase the last meaningful state of a node.
    if (node.status !== "Unknown" || node.unreachable || !before) previous.set(node.id, node);
  }

  let { leader, failover } = journal;
  const active = observed.filter((node) => node.role === "Master" && node.status === "Active");
  if (active.length === 1) {
    const { id, name } = active[0];
    if (leader && leader.id !== id && observed.some((node) => node.id === leader?.id)) {
      failover = {
        at, from: { id: leader.id, name: leader.name }, to: { id, name },
        beforeApplication: leader.applicationId, afterApplication: applicationId,
        survivingWorkers: observed.filter((node) => node.role === "Worker" && node.status === "Online").map((node) => node.id),
      };
      append(id, "elected", name + " took over as active Master from " + leader.name, "recovery");
    }
    if (failover?.to.id === id && !failover.afterApplication && applicationId) failover = { ...failover, afterApplication: applicationId };
    leader = { id, name, applicationId: applicationId ?? (leader?.id === id ? leader.applicationId : null) };
  }

  journal = {
    members: observed.map(({ id }) => previous.get(id)!),
    leader, failover,
    events: [...events.reverse(), ...journal.events].slice(0, 60),
  };
  const contents = JSON.stringify(journal);
  if (contents !== saved) {
    const temp = join(directory, "spark-cluster-" + randomUUID() + ".tmp");
    try {
      await mkdir(directory, { recursive: true });
      await writeFile(temp, contents, { mode: 0o600 });
      await rename(temp, file);
      saved = contents;
    } catch {
      await rm(temp, { force: true }).catch(() => {});
    }
  }
  return { clusterEvents: journal.events, failover, clusterHistoryAvailable: contents === saved };
}

export function observeCluster(members: ClusterNode[] | null, applicationId: string | null, at: string):
Promise<Pick<TopologySnapshot, "clusterEvents" | "failover" | "clusterHistoryAvailable">> {
  if (!members) return Promise.resolve({ clusterEvents: [], failover: null, clusterHistoryAvailable: true });
  const result = pending.then(() => record(members, applicationId, at));
  pending = result.then(() => {}, () => {});
  return result;
}
