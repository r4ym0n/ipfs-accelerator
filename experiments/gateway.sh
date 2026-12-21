set -eu
repo(){
 export IPFS_PATH=/tmp/$1
 mkdir -p "$IPFS_PATH"
 echo 18 > "$IPFS_PATH/version"
 echo '{"Identity":{"PeerID":"Qmaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},"Datastore":{"Spec":{"type":"levelds","path":"datastore","compression":"none"}}}' > "$IPFS_PATH/config"
 printf '%s' '{"path":"datastore","type":"levelds"}' > "$IPFS_PATH/datastore_spec"
}
repo gateway
exec /probe gateway
