"use strict";

const path = require("path");
const fs = require("fs");
const { probeSpzVinProviders } = require("../lib/spz-vin-probe");

loadEnvFile(path.join(__dirname, "..", ".env"));

async function main() {
  const args = parseArgs(process.argv.slice(2));

  if (!args.plate) {
    console.error("Pouziti: npm run probe:spz-vin -- --plate 5AC5678 [--provider pvzp-direct] [--timeout 8000] [--json]");
    process.exit(1);
  }

  let report = null;
  try {
    report = await probeSpzVinProviders({
      plate: args.plate,
      provider: args.provider,
      timeoutMs: args.timeout
    });
  } catch (error) {
    console.error(error.message);
    process.exit(1);
  }

  if (args.json) {
    console.log(JSON.stringify(report, null, 2));
  } else {
    printReport(report);
  }

  process.exit(report.summary.directWorks ? 0 : 2);
}

function printReport(report) {
  console.log(`SPZ: ${report.plate}`);
  if (report.egress) {
    console.log(
      report.egress.ip
        ? `Vychozi (egress) IP tohoto prostredi: ${report.egress.ip}`
        : `Egress IP se nepodarilo zjistit (${report.egress.error || `HTTP ${report.egress.httpStatus}`}).`
    );
  }
  if (report.configError) {
    console.log(`Varovani konfigurace: ${report.configError}`);
  }
  console.log("");

  report.results.forEach((entry) => {
    const status = entry.httpStatus != null ? `HTTP ${entry.httpStatus}` : "bez odpovedi";
    const latency = entry.latencyMs != null ? `${entry.latencyMs} ms` : "-";
    console.log(`[${entry.verdict}] ${entry.name} (${status}, ${latency})`);
    console.log(`  URL: ${entry.method} ${entry.url}`);
    if (entry.vin) {
      console.log(`  VIN: ${entry.vin}`);
    }
    if (entry.vinCandidates.length > 1) {
      console.log(`  Dalsi kandidati: ${entry.vinCandidates.slice(1).join(", ")}`);
    }
    if (entry.blockIndicators.length > 0) {
      console.log(`  Indikatory blokace: ${entry.blockIndicators.join(", ")}`);
    }
    if (entry.error) {
      console.log(`  Chyba: ${entry.error}`);
    }
    if (!entry.vin && entry.bodySnippet) {
      console.log(`  Odpoved (zacatek): ${entry.bodySnippet.replace(/\s+/g, " ").slice(0, 200)}`);
    }
    console.log("");
  });

  if (report.summary.directWorks) {
    console.log(`Primy SPZ->VIN prevod funguje bez tunelu pres: ${report.summary.workingProviders.join(", ")}`);
  } else {
    console.log("Zadny provider nevratil VIN naprimo. Zkontrolujte indikatory blokace vyse.");
  }
}

function parseArgs(argv) {
  const args = { plate: "", provider: "", timeout: null, json: false };

  for (let index = 0; index < argv.length; index += 1) {
    const current = argv[index];
    const readValue = () => {
      if (current.includes("=")) {
        return current.slice(current.indexOf("=") + 1);
      }
      index += 1;
      return argv[index] || "";
    };

    if (current === "--json") {
      args.json = true;
    } else if (current.startsWith("--plate")) {
      args.plate = readValue();
    } else if (current.startsWith("--provider")) {
      args.provider = readValue();
    } else if (current.startsWith("--timeout")) {
      args.timeout = Number(readValue()) || null;
    } else if (!current.startsWith("--") && !args.plate) {
      args.plate = current;
    }
  }

  return args;
}

function loadEnvFile(filePath) {
  if (!fs.existsSync(filePath)) {
    return;
  }

  fs.readFileSync(filePath, "utf8")
    .split(/\r?\n/)
    .forEach((line) => {
      const trimmed = line.trim();
      if (!trimmed || trimmed.startsWith("#")) {
        return;
      }

      const separatorIndex = trimmed.indexOf("=");
      if (separatorIndex === -1) {
        return;
      }

      const key = trimmed.slice(0, separatorIndex).trim();
      const value = trimmed.slice(separatorIndex + 1).trim();
      if (!(key in process.env)) {
        process.env[key] = value;
      }
    });
}

main();
