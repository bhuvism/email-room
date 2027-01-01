package imap

import (
	"bufio"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	goimap "github.com/emersion/go-imap"
	"github.com/emersion/go-imap/client"
)

// A flood of new mail during a command must not hold up the command's answer.
func TestNotices_AFloodDoesNotBlockTheConnection(t *testing.T) {
	ours, theirs := net.Pipe()
	defer theirs.Close()
	go func() {
		fmt.Fprint(theirs, "* PREAUTH ready\r\n")
		for in := bufio.NewScanner(theirs); in.Scan(); {
			tag, command, _ := strings.Cut(in.Text(), " ")
			if strings.Contains(command, "SEARCH") {
				for i := range 100 {
					fmt.Fprintf(theirs, "* %d EXISTS\r\n", i+2)
				}
				fmt.Fprint(theirs, "* SEARCH 7\r\n")
			}
			fmt.Fprintf(theirs, "%s OK done\r\n", tag)
		}
	}()
	c, err := client.New(ours)
	if err != nil {
		t.Fatal(err)
	}
	newMail := notices(c)
	if _, err := c.Select("INBOX", true); err != nil {
		t.Fatal(err)
	}

	found := make(chan []uint32, 1)
	go func() {
		uids, _ := c.UidSearch(goimap.NewSearchCriteria())
		found <- uids
	}()
	select {
	case uids := <-found:
		if len(uids) != 1 || uids[0] != 7 {
			t.Errorf("found %v", uids)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the search never got its answer")
	}
	select {
	case <-newMail:
	case <-time.After(time.Second):
		t.Error("new mail was not reported")
	}
}
