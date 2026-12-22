import { useEffect, useState } from "react";
import { AppState, FlatList, StyleSheet, Text, View } from "react-native";
import { Aptos, AptosConfig, Network } from "@aptos-labs/ts-sdk";
import { AptosClient, sendOnce } from "@streamd/aptos";
import { StreamdProvider, useEvents, useLogs } from "@streamd/react";

// A handle has its own endpoint. A module event is found by downloading every transaction,
// which is about 2 MB per hundred on mainnet and falls behind the head.
const BLOCKS = {
  kind: "handle",
  accountAddress: "0x1",
  eventHandleStruct: "0x1::block::BlockResource",
  fieldName: "new_block_events",
} as const;

const client = new AptosClient({
  // Metro resolves the SDK's browser client, which hides a 429's status; sendOnce keeps it
  aptos: new Aptos(new AptosConfig({ network: Network.MAINNET, client: sendOnce(30_000) })),
  // the anonymous fullnode limits by IP address, and a phone may share one
  maxRequestsPerSecond: 2,
});

function Feed() {
  const { data, error: queryError, loading } = useLogs(BLOCKS, { fromVersion: -200n, limit: 3 });
  const { events, error, status } = useEvents<{ height: string }>(BLOCKS, {
    // without a start, a handle is read from its first event, which public nodes have pruned
    fromVersion: -100n,
    pollInterval: 3_000,
    batchSize: 100,
    maxEvents: 12,
  });
  const [appState, setAppState] = useState<string>(AppState.currentState ?? "unknown");
  const newest = events.at(-1)?.version;

  useEffect(() => {
    const subscription = AppState.addEventListener("change", (next) => {
      console.log(`app ${next} ${new Date().toISOString()}`);
      setAppState(next);
    });
    return () => subscription.remove();
  }, []);

  useEffect(() => {
    if (newest !== undefined) console.log(`live ${newest} ${new Date().toISOString()}`);
  }, [newest]);

  return (
    <View style={styles.screen}>
      <Text style={styles.title}>useLogs {loading ? "loading" : `${data?.length ?? 0} events`}</Text>
      {data?.map((event) => (
        <Text key={`${event.version}:${event.eventIndex}`} style={styles.row}>
          v{String(event.version)}
        </Text>
      ))}
      <Text style={styles.title}>
        useEvents {status}, app {appState}
      </Text>
      {(error ?? queryError) && <Text style={styles.error}>{(error ?? queryError)?.message}</Text>}
      <FlatList
        data={[...events].reverse()}
        keyExtractor={(event) => `${event.version}:${event.eventIndex}`}
        renderItem={({ item }) => (
          <Text style={styles.row}>
            v{String(item.version)} block {item.data.height}
          </Text>
        )}
      />
    </View>
  );
}

export default function App() {
  return (
    <StreamdProvider client={client}>
      <Feed />
    </StreamdProvider>
  );
}

const styles = StyleSheet.create({
  screen: { flex: 1, backgroundColor: "#fff", paddingHorizontal: 16, paddingTop: 64 },
  title: { fontWeight: "600", marginVertical: 8 },
  row: { fontVariant: ["tabular-nums"] },
  error: { color: "#b00020" },
});
