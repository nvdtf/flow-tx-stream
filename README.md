# Flow Transaction Stream

A beautiful terminal UI for streaming Flow blockchain transactions in real-time.

![Go](https://img.shields.io/badge/Go-1.21+-00ADD8?style=flat&logo=go)

## Features

- 🔄 Real-time transaction streaming via Flow Access API
- ✅ Transaction status indicators (success/reverted)
- 📋 Event details with field values
- 🎨 Beautiful terminal output with [lipgloss](https://github.com/charmbracelet/lipgloss)

## Usage

```bash
go run main.go
```

By default, connects to the Flow Emulator at `localhost:3569`.

## Example Output

```
◆ Flow Transaction Stream — Block #12345

┌──────────────────────────────────────────────────────────────────────────
│ TX 8f2a3b...c4d5e6  ✓ SUCCESS
│ Block: 12350
│
│ 📋 Events (2)
│   ├─ TokensDeposited
│   │  A.0x1654653399040a61.FlowToken.TokensDeposited
│   │  ├─ amount: 10.00000000
│   │  └─ to: 0x1234...
│
│   └─ TransactionExecuted
│      A.0xf8d6e0586b0a20c7.FlowManager.TransactionExecuted
│      └─ txHash: 8f2a3b...
└──────────────────────────────────────────────────────────────────────────
```

## License

MIT
