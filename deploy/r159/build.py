from pathlib import Path
base=Path('runs/r148/external.go').read_text()
targets=Path('cmd/accelerator/main.go').read_text().split('const targets = "')[1].split('"')[0]
s=base.replace('n, err := core.NewNode','''if len(os.Args)==2 && os.Args[1]=="control" {bind,socket="127.0.0.1:29881","127.0.0.1:29502"}
 n, err := core.NewNode''')
Path('runs/r158/isolated.go').write_text(s)
s=s.replace('defer n.Close()', '''defer n.Close()
 go func(){
   time.Sleep(2*time.Second)
   log.Printf("before direct peers=%d",len(n.PeerHost.Network().Peers()))
   for _,addr:=range []string{"'''+targets.replace(',','","')+'''"}{
    go func(){
     a,e:=peer.AddrInfoFromString(addr)
     if e!=nil{return}
     ctx,cancel:=context.WithTimeout(context.Background(),8*time.Second)
     defer cancel()
     err:=n.PeerHost.Connect(ctx,*a)
     log.Printf("peer=%s connected=%t",a.ID,err==nil)
    }()
   }
   for {time.Sleep(6*time.Second);log.Printf("peers=%d",len(n.PeerHost.Network().Peers()))}
 }()''')
Path('runs/r159/seeded.go').write_text(s)
