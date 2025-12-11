if (!process.env.HYPERSYNC_TOKEN) {
  process.exit(1);
}

import {
  HypersyncClient,
  JoinMode,
  type Query,
  type EventStream,
  Decoder,
} from "@envio-dev/hypersync-client";
import duckdb from "duckdb";
import fs from "fs";

async function main() {
  const client = new HypersyncClient({
    url: "https://eth.hypersync.xyz",
    apiToken: process.env.HYPERSYNC_TOKEN!,
  });

  const csvPath = "transfers.csv";
  if (fs.existsSync(csvPath)) {
    fs.unlinkSync(csvPath);
  }
  fs.writeFileSync(csvPath, "timestamp,from,to,value\n");

  const query: Query = {
    fromBlock: 19920366,
    logs: [
      {
        address: ["0x80ac24aA929eaF5013f6436cdA2a7ba190f5Cc0b"], // syrupUSDC token address
        topics: [
          [
            "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef",
          ],
        ],
      },
    ],
    // Select the fields we are interested in, notice topics are selected as topic0,1,2,3
    fieldSelection: {
      log: [
        "BlockNumber",
        "LogIndex",
        "TransactionIndex",
        "TransactionHash",
        "Data",
        "Address",
        "Topic0",
        "Topic1",
        "Topic2",
        "Topic3",
      ],
      block: ["Timestamp", "Number"],
    },
    joinMode: JoinMode.Default,
  };

  const decoder = Decoder.fromSignatures([
    "Transfer(address indexed from, address indexed to, uint256 value)",
  ]);

  console.log("Submitting log query...");
  const stream: EventStream = await client.streamEvents(query, {});

  let batch = await stream.recv();

  // create a while loop till
  // streamRecv?.archiveHeight >= streamRecv?.nextBlock

  const rows: string[] = [];

  while (batch) {
    const { data, nextBlock, archiveHeight } = batch;

    let sourceHeight = archiveHeight ?? 0;

    if (!archiveHeight) {
      sourceHeight = await client.getHeight();
    }
    console.log(
      `Received batch nextBlock=${nextBlock} archiveHeight=${archiveHeight}`
    );

    const decoded = await decoder.decodeEvents(data);
    for (let i = 0; i < decoded.length; i++) {
      const event = decoded[i];
      const ts = batch.data[i]?.block?.timestamp;

      const from = event?.indexed[0]?.val ?? "";
      const to = event?.indexed[1]?.val ?? "";
      const value = event?.body[0]?.val ?? "";

      rows.push(`${ts},${from},${to},${value}\n`);
    }

    if (nextBlock >= sourceHeight) {
      console.log("Reached archive height, stopping.");
      break;
    }

    batch = await stream.recv();
  }

  if (rows.length > 0) {
    fs.appendFileSync(csvPath, rows.join("\n") + "\n");
  }

  console.log("CSV written:", csvPath);

  console.log("Importing CSV into DuckDB...");
  importsCsvToDuckDB(csvPath, "transfers");
  console.log("Done.");
}

function importsCsvToDuckDB(csvPath: string, tableName: string) {
  const db = new duckdb.Database("transfers.duckdb");
  const con = db.connect();

  con.exec(`
    CREATE TABLE ${tableName} AS
    SELECT * FROM read_csv('${csvPath}', header = true);
  `);

  con.close();
  console.log(`Data imported into DuckDB table: ${tableName}`);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
