package heaven

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"time"
)

// A project selection belongs to one approval on one deployment. Pin both
// for the life of the client, including every retry and cleanup.
type projectLogin struct {
	host, token, project string
}

var (
	loginHost    = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9.-]*(:[0-9]+)?$`)
	loginToken   = regexp.MustCompile(`^hcli_[A-Za-z0-9_-]+$`)
	loginProject = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)
)

func readProjectLogin() (*projectLogin, error) {
	login := errors.New("heaven: run hvn auth login or set HEAVEN_API_KEY")
	dir := os.Getenv("XDG_CONFIG_HOME")
	if runtime.GOOS == "windows" {
		dir = os.Getenv("LocalAppData")
	} else if dir == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return nil, login
		}
		dir = filepath.Join(home, ".config")
	}
	if !filepath.IsAbs(dir) {
		return nil, login
	}
	root := filepath.Join(dir, "heaven")
	marker, err := os.ReadFile(filepath.Join(root, "hvn-host"))
	if errors.Is(err, os.ErrNotExist) {
		marker, err = os.ReadFile(filepath.Join(root, "project-host"))
	}
	host := strings.TrimSpace(string(marker))
	if err != nil || strings.Contains(host, "..") || !loginHost.MatchString(host) {
		return nil, login
	}
	if domain := os.Getenv("HEAVEN_DOMAIN"); domain != "" && domain != host {
		return nil, errors.New("heaven: HEAVEN_DOMAIN differs from your hvn login. Run hvn auth login --host HOST")
	}
	path := filepath.Join(root, "sign-in", host+".json")
	var session struct {
		ID, Token string
		Expires   time.Time `json:"expires_at"`
	}
	data, err := os.ReadFile(path)
	if err != nil || json.Unmarshal(data, &session) != nil || session.ID == "" || !loginToken.MatchString(session.Token) || !session.Expires.After(time.Now()) {
		return nil, login
	}
	var choice struct{ Session, Project string }
	data, err = os.ReadFile(path + ".project")
	if err != nil || json.Unmarshal(data, &choice) != nil || choice.Session != session.ID || !loginProject.MatchString(choice.Project) {
		return nil, errors.New("heaven: run hvn project use to select a project")
	}
	if id := os.Getenv("HEAVEN_PROJECT_ID"); id != "" && id != choice.Project {
		return nil, errors.New("heaven: HEAVEN_PROJECT_ID differs from the project selected with hvn project use")
	}
	return &projectLogin{host, session.Token, choice.Project}, nil
}
