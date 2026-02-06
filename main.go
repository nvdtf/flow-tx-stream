package main

import (
	"context"
	"fmt"
	"strings"

	"github.com/charmbracelet/lipgloss"
	"github.com/onflow/flow-go-sdk"
	"github.com/onflow/flow-go-sdk/access"
	"github.com/onflow/flow-go-sdk/access/grpc"
)

var (
	ctx        = context.Background()
	flowClient access.Client
)

// Styles
var (
	titleStyle = lipgloss.NewStyle().
			Bold(true).
			Foreground(lipgloss.Color("#7DD3FC")).
			Background(lipgloss.Color("#0C4A6E")).
			Padding(0, 2).
			MarginBottom(1)

	txStyle = lipgloss.NewStyle().
		Bold(true).
		Foreground(lipgloss.Color("#4ADE80"))

	txIDStyle = lipgloss.NewStyle().
			Foreground(lipgloss.Color("#86EFAC"))

	blockStyle = lipgloss.NewStyle().
			Foreground(lipgloss.Color("#94A3B8"))

	eventHeaderStyle = lipgloss.NewStyle().
				Bold(true).
				Foreground(lipgloss.Color("#FBBF24"))

	eventTypeStyle = lipgloss.NewStyle().
			Bold(true).
			Foreground(lipgloss.Color("#E879F9"))

	eventFullTypeStyle = lipgloss.NewStyle().
				Foreground(lipgloss.Color("#A78BFA")).
				Italic(true)

	fieldNameStyle = lipgloss.NewStyle().
			Foreground(lipgloss.Color("#38BDF8"))

	fieldValueStyle = lipgloss.NewStyle().
			Foreground(lipgloss.Color("#E2E8F0"))

	borderStyle = lipgloss.NewStyle().
			Foreground(lipgloss.Color("#475569"))

	errorStyle = lipgloss.NewStyle().
			Bold(true).
			Foreground(lipgloss.Color("#EF4444")).
			Background(lipgloss.Color("#450A0A")).
			Padding(0, 2)

	successBadge = lipgloss.NewStyle().
			Bold(true).
			Foreground(lipgloss.Color("#22C55E")).
			Background(lipgloss.Color("#14532D")).
			Padding(0, 1)

	failedBadge = lipgloss.NewStyle().
			Bold(true).
			Foreground(lipgloss.Color("#FEF2F2")).
			Background(lipgloss.Color("#DC2626")).
			Padding(0, 1)

	errorMsgStyle = lipgloss.NewStyle().
			Foreground(lipgloss.Color("#FCA5A5")).
			Italic(true)
)

func main() {
	var err error
	flowClient, err = grpc.NewClient(grpc.EmulatorHost)
	panicIfError(err)

	header, err := flowClient.GetLatestBlockHeader(ctx, true)
	panicIfError(err)

	startingHeight := header.Height - 60

	fmt.Println()
	fmt.Println(titleStyle.Render(fmt.Sprintf("◆ Flow Transaction Stream — Block #%d", startingHeight)))
	fmt.Println()

	flowChan, errChan, initErr := flowClient.SubscribeExecutionDataByBlockHeight(ctx, startingHeight)
	panicIfError(initErr)

	for {
		select {
		case <-ctx.Done():
			return
		case data, ok := <-flowChan:
			if !ok {
				panic("data is not ok")
			}
			blockHeight := data.Height
			for _, chunk := range data.ExecutionData.ChunkExecutionData {
				// Build a map of transaction results by ID
				txResults := make(map[string]*flow.LightTransactionResult)
				for _, result := range chunk.TransactionResults {
					txResults[result.TransactionID.String()] = result
				}

				// Collect all events for this chunk
				var allEvents []*flow.Event
				allEvents = append(allEvents, chunk.Events...)

				for _, tx := range chunk.Transactions {
					// Find events belonging to this transaction
					txID := tx.ID().String()
					var txEvents []*flow.Event
					for _, evt := range allEvents {
						if evt.TransactionID.String() == txID {
							txEvents = append(txEvents, evt)
						}
					}

					// Get transaction result
					result := txResults[txID]
					printTransaction(blockHeight, txID, txEvents, result)
				}
			}
		case err, ok := <-errChan:
			if !ok {
				panic("error channel is closed")
			}
			fmt.Println(errorStyle.Render("✗ ERROR: " + err.Error()))
			fmt.Println()
		}
	}
}

func printTransaction(blockHeight uint64, txID string, events []*flow.Event, result *flow.LightTransactionResult) {
	if len(events) == 0 {
		return // Skip transactions with no events
	}

	b := borderStyle.Render

	// Determine status
	failed := result != nil && result.Failed
	statusBadge := successBadge.Render("✓ SUCCESS")
	if failed {
		statusBadge = failedBadge.Render("✗ REVERTED")
	}

	// Header
	fmt.Println(b("┌──────────────────────────────────────────────────────────────────────────"))
	fmt.Printf("%s %s %s  %s\n", b("│"), txStyle.Render("TX"), txIDStyle.Render(txID), statusBadge)
	fmt.Printf("%s %s\n", b("│"), blockStyle.Render(fmt.Sprintf("Block: %d", blockHeight)))

	// If failed, fetch full transaction result to get the error
	if failed {
		txIdentifier := flow.HexToID(txID)
		fullResult, err := flowClient.GetTransactionResult(ctx, txIdentifier)
		if err == nil && fullResult.Error != nil {
			fmt.Printf("%s %s\n", b("│"), errorMsgStyle.Render("Error: "+fullResult.Error.Error()))
		}

		// Also check events for additional error context
		eventErrorMsg := findErrorInEvents(events)
		if eventErrorMsg != "" {
			fmt.Printf("%s %s\n", b("│"), blockStyle.Render("Event details: "+eventErrorMsg))
		}
	}

	fmt.Println(b("│"))

	// Events
	fmt.Printf("%s %s\n", b("│"), eventHeaderStyle.Render(fmt.Sprintf("📋 Events (%d)", len(events))))

	for i, event := range events {
		isLast := i == len(events)-1
		connector := "├"
		if isLast {
			connector = "└"
		}

		// Extract short event type name
		eventType := string(event.Type)
		parts := strings.Split(eventType, ".")
		shortType := parts[len(parts)-1]

		fmt.Printf("%s   %s %s\n", b("│"), b(connector+"─"), eventTypeStyle.Render(shortType))
		fmt.Printf("%s   %s  %s\n", b("│"), getConnector(isLast), eventFullTypeStyle.Render(eventType))

		// Print event fields from Cadence value
		fields := event.Value.FieldsMappedByName()
		fieldNames := make([]string, 0, len(fields))
		for name := range fields {
			fieldNames = append(fieldNames, name)
		}

		for j, fieldName := range fieldNames {
			fieldLast := j == len(fieldNames)-1
			lineChar := "│"
			if isLast {
				lineChar = " "
			}
			fieldConnector := "├"
			if fieldLast {
				fieldConnector = "└"
			}

			fmt.Printf("%s   %s  %s %s %s\n",
				b("│"),
				b(lineChar),
				b(fieldConnector+"─"),
				fieldNameStyle.Render(fieldName+":"),
				fieldValueStyle.Render(fmt.Sprintf("%v", fields[fieldName])))
		}

		if !isLast {
			fmt.Println(b("│"))
		}
	}

	fmt.Println(b("└──────────────────────────────────────────────────────────────────────────"))
	fmt.Println()
}

func getConnector(isLast bool) string {
	if isLast {
		return borderStyle.Render(" ")
	}
	return borderStyle.Render("│")
}

func findErrorInEvents(events []*flow.Event) string {
	for _, event := range events {
		eventType := string(event.Type)
		// Look for failure-related events or error fields
		if strings.Contains(eventType, "TransactionExecuted") ||
			strings.Contains(eventType, "Error") ||
			strings.Contains(eventType, "Failed") {
			fields := event.Value.FieldsMappedByName()
			// Check common error field names
			for _, fieldName := range []string{"errorMessage", "error", "message", "errorCode", "reason"} {
				if val, ok := fields[fieldName]; ok {
					str := fmt.Sprintf("%v", val)
					if str != "" && str != "nil" && str != "\"\"" {
						return str
					}
				}
			}
		}
	}
	return ""
}

func panicIfError(err error) {
	if err != nil {
		panic(err)
	}
}
