package investigator

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// ManagerStatus calls the installed manager's read-only docker_status tool
// over local stdio and returns only the file processor's Docker services.
func ManagerStatus(ctx context.Context, binary string) (map[string]string, error) {
	if !filepath.IsAbs(binary) {
		return nil, fmt.Errorf("manager binary must be an absolute path")
	}
	ctx, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, binary)
	cmd.Env = []string{"HOME=" + os.Getenv("HOME"), "PATH=" + os.Getenv("PATH")}
	client := mcp.NewClient(&mcp.Implementation{Name: "incident-investigator", Version: "0.2.0"}, nil)
	session, err := client.Connect(ctx, &mcp.CommandTransport{Command: cmd}, nil)
	if err != nil {
		return nil, fmt.Errorf("could not start the local Raj DevOps Manager MCP session")
	}
	defer session.Close()
	response, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "docker_status", Arguments: map[string]any{}})
	if err != nil || response.IsError {
		return nil, fmt.Errorf("Raj DevOps Manager could not read Docker status")
	}
	content, _ := response.StructuredContent.(map[string]any)
	output, ok := content["output"].(string)
	if !ok || content["truncated"] == true {
		return nil, fmt.Errorf("Raj DevOps Manager returned incomplete Docker status")
	}
	return fileProcessorServices(output), nil
}

func fileProcessorServices(output string) map[string]string {
	services := make(map[string]string)
	for _, line := range strings.Split(output, "\n") {
		fields := strings.Fields(line)
		if len(fields) < 3 {
			continue
		}
		switch fields[0] {
		case "fileprocessor-postgres", "fileprocessor-kafka", "fileprocessor-redis", "fileprocessor-minio":
			services[fields[0]] = strings.Join(fields[2:], " ")
		}
	}
	return services
}
