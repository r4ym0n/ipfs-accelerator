"""Decode received NATS records as bytes. Never save frames or connection options."""
import json
class Reader:
    def __init__(self):
        self.buf=bytearray()
    def feed(self,data):
        self.buf.extend(data if isinstance(data,bytes) else data.encode())
        if len(self.buf)>16<<20:raise ValueError('buffer limit')
        while True:
            i=self.buf.find(b'\r\n')
            if i<0:return
            parts=bytes(self.buf[:i]).split()
            if not parts or parts[0] not in (b'MSG',b'HMSG'):
                del self.buf[:i+2]
                if parts and parts[0] in (b'INFO',b'PING',b'PONG',b'-ERR',b'+OK'):
                    yield parts[0].decode(),b''
                continue
            h=parts[0]==b'HMSG'
            if len(parts) not in (4+h,5+h):raise ValueError('bad line')
            size=int(parts[-1])
            header=int(parts[-2]) if h else 0
            if not 0<=header<=size<=8<<20:raise ValueError('bad lengths')
            end=i+2+size
            if len(self.buf)<end+2:return
            if self.buf[end:end+2]!=b'\r\n':raise ValueError('bad delimiter')
            payload=bytes(self.buf[i+2+header:end])
            del self.buf[:end+2]
            yield parts[1].decode('ascii'),payload

def parse(payload):
    value=json.loads(payload)
    if isinstance(value,str):value=json.loads(value)
    return value if isinstance(value,dict) else {}
