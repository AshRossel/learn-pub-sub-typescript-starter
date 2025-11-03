import amqp from "amqplib";
import process from "process";

async function main() {
  async function handleSignal() {
    try {
      console.log("The program is closing the connection and shutting down...");
      await connection.close();
    } catch (error) {
      console.error("Error closing RabbitMQ connection:", error);
    } finally {
      process.exit(0);
    }
  }

  const connectionURL = "amqp://guest:guest@localhost:5672/";
  const connection = await amqp.connect(connectionURL);
  console.log("The connection was successful.");
  console.log("Starting Peril server...");

  process.on("SIGTERM", handleSignal);
  process.on("SIGINT", handleSignal);
}

main().catch((err) => {
  console.error("Fatal error:", err);
  process.exit(1);
});
