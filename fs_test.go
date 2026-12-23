package heaven_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	heaven "github.com/heavendotdev/sdk-go"
)

const digest = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"

func TestFSSendsEachOperation(t *testing.T) {
	ctx := context.Background()
	for _, c := range []struct {
		body string
		run  func(heaven.SandboxFS) error
	}{
		{`{"op":"mkdir","path":"/work/a"}`, func(f heaven.SandboxFS) error {
			return f.Mkdir(ctx, "/work/a", heaven.SandboxMkdirOptions{IdempotencyKey: "k"})
		}},
		{`{"op":"mkdir","path":"/work/a/b","parents":true}`, func(f heaven.SandboxFS) error {
			return f.Mkdir(ctx, "/work/a/b", heaven.SandboxMkdirOptions{Parents: true, IdempotencyKey: "k"})
		}},
		{`{"op":"remove","path":"/work/a b?#%2f"}`, func(f heaven.SandboxFS) error { return f.Remove(ctx, "/work/a b?#%2f", "k") }},
		{`{"op":"rename","path":"/work/a","to":"/work/b"}`, func(f heaven.SandboxFS) error { return f.Rename(ctx, "/work/a", "/work/b", "k") }},
		{`{"op":"edit","path":"/work/a","old_text":"x","new_text":""}`, func(f heaven.SandboxFS) error {
			_, err := f.Edit(ctx, "/work/a", heaven.SandboxEdit{OldText: "x", IdempotencyKey: "k"})
			return err
		}},
		{`{"op":"edit","path":"/work/a","old_text":"x\n","new_text":"é","expected_sha256":"` + digest + `"}`, func(f heaven.SandboxFS) error {
			_, err := f.Edit(ctx, "/work/a", heaven.SandboxEdit{OldText: "x\n", NewText: "é", ExpectedSHA256: digest, IdempotencyKey: "k"})
			return err
		}},
	} {
		// A lost answer: the same change goes again with the same key.
		withClock(t, func(t *testing.T) {
			f := script(t, sandbox("running", nil), reply{}, reply{200, `{"sandbox":"s","sha256":"` + digest + `"}`}, refusal(409, "file_refused", fields{"hint": "new"}))
			fs := running(t, f).FS()
			if err := c.run(fs); err != nil {
				t.Fatal(err)
			}
			for _, r := range f.seen[1:] {
				same(t, []string{r.line(), r.Key, r.Body}, []string{"POST /v2/sandboxes/s/fs", "k", f.seen[1].Body})
				sameJSON(t, r.Body, c.body)
			}
			same(t, len(f.seen), 3)
			if e := apiError(t, c.run(fs)); e.Code != "file_refused" || e.IdempotencyKey != "k" || !strings.Contains(string(e.Raw()), `"hint":"new"`) {
				t.Fatal(e)
			}
		})
	}
}

func TestFSReads(t *testing.T) {
	ctx := context.Background()
	f := script(t, sandbox("running", nil), reply{200, `{"sandbox":"s","entry":{"path":"/work/big","kind":"file","size":5000000000}}`},
		reply{200, `{"sandbox":"s","exists":true}`}, reply{200, `{"sandbox":"s","exists":false}`}, refusal(404, "path_not_found", nil),
		reply{200, `{"sandbox":"s"}`}, reply{200, `{"sandbox":"s"}`}, reply{200, `{"sandbox":"s"}`})
	fs := running(t, f).FS()
	entry, err := fs.Stat(ctx, "/work/big")
	if err != nil || entry != (heaven.SandboxFSEntry{Path: "/work/big", Kind: "file", Size: 5_000_000_000}) {
		t.Fatal(entry, err)
	}
	for _, want := range []bool{true, false} {
		if ok, err := fs.Exists(ctx, "/work/a"); ok != want || err != nil {
			t.Fatal(ok, err)
		}
	}
	sameJSON(t, f.seen[1].Body, `{"op":"stat","path":"/work/big"}`)
	sameJSON(t, f.seen[2].Body, `{"op":"exists","path":"/work/a"}`)
	// A read changes nothing, so it has no key to repeat it with.
	same(t, f.seen[1].Key+f.seen[2].Key, "")
	_, err = fs.Stat(ctx, "/work/a")
	same(t, []string{apiError(t, err).Code, apiError(t, err).IdempotencyKey}, []string{"path_not_found", ""})
	// An answer without the fact is not a "no".
	_, exists := fs.Exists(ctx, "/work/a")
	_, stat := fs.Stat(ctx, "/work/a")
	var list error
	for _, list = range fs.List(ctx, "/work") {
	}
	for _, err := range []error{exists, stat, list} {
		if e := apiError(t, err); e.Code != "no_answer" || strings.Contains(e.Message, "idempotency key") {
			t.Error(e.Code, e.Message)
		}
	}
}

func TestFSReadsEveryPage(t *testing.T) {
	ctx := context.Background()
	page := func(next string, names ...string) reply {
		var entries []string
		for _, name := range names {
			entries = append(entries, fmt.Sprintf(`{"path":"/work/%s","kind":"directory","size":0}`, name))
		}
		return reply{200, `{"sandbox":"s","entries":[` + strings.Join(entries, ",") + `]` + next + `}`}
	}
	read := func(f *fake, entries func(heaven.SandboxFS) func(func(heaven.SandboxFSEntry, error) bool)) (got []string, err error) {
		for entry, err := range entries(running(t, f).FS()) {
			if err != nil {
				return got, err
			}
			got = append(got, entry.Path+" "+entry.Kind)
		}
		return got, nil
	}
	list := func(fs heaven.SandboxFS) func(func(heaven.SandboxFSEntry, error) bool) { return fs.List(ctx, "/work") }

	f := script(t, sandbox("running", nil), page(`,"next":"c1"`, "a"), page(`,"next":"c2"`), page(`,"next":null`, "b"))
	got, err := read(f, list)
	if err != nil {
		t.Fatal(err)
	}
	same(t, got, []string{"/work/a directory", "/work/b directory"})
	for i, body := range []string{`{"op":"list","path":"/work","limit":200}`, `{"op":"list","path":"/work","cursor":"c1","limit":200}`,
		`{"op":"list","path":"/work","cursor":"c2","limit":200}`} {
		sameJSON(t, f.seen[i+1].Body, body)
	}

	// A search that takes long can answer nothing yet, also at first.
	f = script(t, sandbox("running", nil), page(`,"next":"c1"`), page(`,"next":"c2"`), page("", "a*b"))
	if got, err = read(f, func(fs heaven.SandboxFS) func(func(heaven.SandboxFSEntry, error) bool) {
		return fs.Search(ctx, "/work", "a*")
	}); err != nil || len(got) != 1 {
		t.Fatal(got, err)
	}
	for i, body := range []string{`{"op":"search","path":"/work","query":"a*","limit":200}`, `{"op":"search","path":"/work","query":"a*","cursor":"c1","limit":200}`,
		`{"op":"search","path":"/work","query":"a*","cursor":"c2","limit":200}`} {
		sameJSON(t, f.seen[i+1].Body, body)
	}

	// Leaving the loop asks for no more, and an error ends it.
	f = script(t, sandbox("running", nil), page(`,"next":"c1"`, "a", "b"))
	for range running(t, f).FS().List(ctx, "/work") {
		break
	}
	same(t, len(f.seen), 2)
	f = script(t, sandbox("running", nil), page(`,"next":"c1"`, "a"), refusal(409, "wrong_state", nil))
	if got, err = read(f, list); len(got) != 1 || apiError(t, err).Code != "wrong_state" {
		t.Fatal(got, err)
	}
	// A cursor that leads to itself would never end.
	f = script(t, sandbox("running", nil), page(`,"next":"c1"`, "a"), page(`,"next":"c1"`, "a"))
	if got, err = read(f, list); len(got) != 1 || apiError(t, err).Code != "no_answer" {
		t.Fatal(got, err)
	}
}

// An edit answers the digest for the next one. One that the sandbox did not
// confirm is not sent again.
func TestFSEditAnswers(t *testing.T) {
	ctx := context.Background()
	f := script(t, sandbox("running", nil), reply{200, `{"sandbox":"s","sha256":"` + digest + `"}`}, refusal(409, "outcome_unknown", nil))
	fs := running(t, f).FS()
	if sum, err := fs.Edit(ctx, "a", heaven.SandboxEdit{OldText: "x", NewText: "y"}); sum != digest || err != nil {
		t.Fatal(sum, err)
	}
	sum, err := fs.Edit(ctx, "a", heaven.SandboxEdit{OldText: "x", NewText: "y", IdempotencyKey: "k"})
	if e := apiError(t, err); sum != "" || e.Code != "outcome_unknown" || e.IdempotencyKey != "k" {
		t.Fatal(sum, e)
	}
	same(t, len(f.seen), 3)
}

// An answer that lacks what Heaven always says is no answer. It is no empty
// folder, no "no" and no change that was made.
func TestUnreadableFSAnswers(t *testing.T) {
	ctx := context.Background()
	list := func(fs heaven.SandboxFS) (err error) {
		for _, err = range fs.List(ctx, "/work") {
		}
		return err
	}
	stat := func(fs heaven.SandboxFS) error { _, err := fs.Stat(ctx, "a"); return err }
	exists := func(fs heaven.SandboxFS) error { _, err := fs.Exists(ctx, "a"); return err }
	remove := func(fs heaven.SandboxFS) error { return fs.Remove(ctx, "a", "k") }
	// An empty digest would take the guard off the next edit.
	edit := func(fs heaven.SandboxFS) error {
		sum, err := fs.Edit(ctx, "a", heaven.SandboxEdit{OldText: "x", NewText: "y", ExpectedSHA256: "ab", IdempotencyKey: "k"})
		same(t, sum, "")
		return err
	}
	for _, c := range []struct {
		body, key string
		call      func(heaven.SandboxFS) error
	}{
		{`{"sandbox":"s","entries":null}`, "", list},
		{`{"sandbox":"s","entries":[null]}`, "", list},
		{`{"sandbox":"s","entries":[{"path":"/work/a","kind":"file"}]}`, "", list},
		{`{"sandbox":"s","entries":{}}`, "", list},
		{`{"entries":[]}`, "", list},
		{`{"sandbox":"s","entry":null}`, "", stat},
		{`{"sandbox":"s","entry":{"path":"/work/a","size":1}}`, "", stat},
		{`{"sandbox":"s","exists":null}`, "", exists},
		{`{"sandbox":"s","exists":"no"}`, "", exists},
		{`{}`, "k", remove},
		{`{"sandbox":"s"}`, "k", edit},
		{`{"sandbox":"s","sha256":null}`, "k", edit},
		{`{"sandbox":"s","sha256":""}`, "k", edit},
		{`{"sandbox":"s","sha256":7}`, "k", edit},
		{`{"sandbox":"s","sha256":"` + digest[1:] + `"}`, "k", edit},
		{`{"sandbox":"s","sha256":"` + digest + `0"}`, "k", edit},
		{`{"sandbox":"s","sha256":"` + strings.ToUpper(digest) + `"}`, "k", edit},
		{`{"sha256":"` + digest + `"}`, "k", edit},
	} {
		f := script(t, sandbox("running", nil), reply{200, c.body})
		if e := apiError(t, c.call(running(t, f).FS())); e.Code != "no_answer" || e.IdempotencyKey != c.key || len(f.seen) != 2 {
			t.Error(c.body, e, lines(f.seen))
		}
	}
	// What a newer Heaven adds is left out.
	f := script(t, sandbox("running", nil), reply{200, `{"sandbox":"s","new":1,"entry":{"path":"/work/a","kind":"door","size":0,"new":{}}}`})
	if entry, err := running(t, f).FS().Stat(ctx, "a"); err != nil || entry != (heaven.SandboxFSEntry{Path: "/work/a", Kind: "door"}) {
		t.Fatal(entry, err)
	}
}

func TestFSRefusesWhatJSONWouldChange(t *testing.T) {
	ctx := context.Background()
	f := script(t, sandbox("running", nil))
	fs := running(t, f).FS()
	edit := func(edit heaven.SandboxEdit) error {
		_, err := fs.Edit(ctx, "/work/a", edit)
		return err
	}
	ended, cancel := context.WithCancel(ctx)
	cancel()
	for name, err := range map[string]error{
		"path that is not text":     fs.Remove(ctx, "/work/\xff", ""),
		"NUL":                       fs.Remove(ctx, "/work/a\x00b", ""),
		"new path that is not text": fs.Rename(ctx, "/work/a", "/work/\xff", ""),
		"nothing to replace":        edit(heaven.SandboxEdit{NewText: "x"}),
		"text that is not text":     edit(heaven.SandboxEdit{OldText: "x", NewText: "\xff"}),
		"key":                       fs.Remove(ctx, "/work/a", "a/b"),
		"ended context":             fs.Remove(ended, "/work/a", ""),
	} {
		if err == nil {
			t.Error("sent", name)
		}
	}
	same(t, len(f.seen), 1)
}
