package internal

import (
	"context"
	"testing"

	"github.com/ipld/go-ipld-prime"
	_ "github.com/ipld/go-ipld-prime/codec/dagjson"
	cidlink "github.com/ipld/go-ipld-prime/linking/cid"
	"github.com/ipni/go-libipni/ingest/schema"
)

func TestCollectCidsSingleAdChain(t *testing.T) {
	ctx := context.Background()
	store := newProviderClientStore()
	client := &ProviderClient{store: store}

	ad := schema.Advertisement{
		Provider:  "12D3KooWKTMKoNRJUwdGjuoY3FdtXzARas9UczGsPLw2MgPaLCnh",
		ContextID: []byte("ctx"),
		Entries:   schema.NoEntries,
	}
	node, err := ad.ToNode()
	if err != nil {
		t.Fatalf("ad.ToNode: %v", err)
	}
	lnk, err := store.LinkSystem.Store(ipld.LinkContext{Ctx: ctx}, schema.Linkproto, node)
	if err != nil {
		t.Fatalf("Store: %v", err)
	}
	headCid := lnk.(cidlink.Link).Cid

	got, err := client.collectCids(ctx, headCid, 5)
	if err != nil {
		t.Fatalf("collectCids: %v", err)
	}
	if len(got) != 1 || got[0] != headCid {
		t.Fatalf("expected [%s], got %v", headCid, got)
	}
}
