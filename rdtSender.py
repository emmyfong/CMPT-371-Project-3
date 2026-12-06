# Name: Alicia Lam (301552532), Emmy Fong (301585818), Truman Ho (301558416)
"""The sending half of the protocol: Go-Back-N and Selective Repeat.

Stop-and-wait is Go-Back-N with a window of one, so build task 1 in a way that
task 2 can widen rather than replace.

Everything below the GIVEN line is written for you, including the argument
parser and the reading of the input file. Implement the class above it.
"""

import argparse
import socket
import sys
import threading
import time

import config
import segment
from segment import RDTSegment, RdtBuffer

MAX_TRIES = 20  # timeouts in a row with nothing heard before giving up
MIN_SSTHRESH = 2
DUP_ACK_LIMIT = 3

class Sender:
    """One direction of a connection, from the application into the channel.

    Two threads. The application thread calls send() and close(); the network
    thread you start in start() owns the socket, receives acknowledgements and
    runs the retransmission timers. They share the window, so decide which lock
    protects which variable and write it down here -- you will be asked.
    
    ----
    The buffer has its own lock in buffer.cv which protects the window (which segments are waiting for an ACK and how many are allowed)
    
    Our lock (self.lock) protects the retransmisssion timer. Both threads change it so they have to take turns. We also hold this lock when we first save the FIN
    
    The retry counter (tries) doesn't need a lock because only the network thread uses it
    """

    def __init__(self, sock, channelAddr, protocol):
        """Set up the window and the timers.

        The window is a segment.RdtBuffer. Size it with config.WINDOW for now.
        In task 5 you replace that with segment.checkWindow(protocol), which
        returns the same number but refuses to run when the configured window is
        too wide for the sequence space; leave it as config.WINDOW until you
        have written windowLimit, because checkWindow asks windowLimit for the
        answer and cannot work before it exists.

        The buffer owns base, next and the segments themselves, so this class
        never touches slots directly: it calls putNext to admit a segment, get
        to fetch one for retransmission, markAcked when an ACK arrives, and
        setLimit when flow control or congestion control narrows the window.

        Beside it you need the receiver's advertised window and your timer
        deadlines, and one threading.Lock of your own to protect them. That lock
        is yours and is not the buffer's: RdtBuffer has its own Condition
        guarding slots, base and next, and never needs yours. Two primitives,
        two jobs -- a Condition where a thread has to wait for the buffer to
        change, a plain Lock where it only has to read and write your own
        fields without another thread doing so at the same time.

        The indices the buffer keeps never wrap; reduce them into the sequence
        space only when a segment is built, so exactly one place in your code
        has to think about wrapping.

        Timers are deadlines, not threads. Keep the time by which an ACK must
        arrive, and None when no timer is running: one deadline for the whole
        window under Go-Back-N, one per segment under Selective Repeat --
        RDTSegment already has a `deadline` attribute for exactly that.
        Cancelling a timer is then an assignment. The value is config.RTO_INIT
        and it does not change; measuring the path is the bonus.
        """
        self.sock = sock
        self.channelAddr = channelAddr
        self.protocol = protocol

        self.buffer = RdtBuffer(segment.checkWindow(protocol))
        self.deadline = None
        self.thread = None
        self.lock = threading.Lock()
        self.fin = None
        self.tries = 0
        self.failed = None
        
        self.cwnd = 1
        self.ssthresh = config.WINDOW
        self.rcWin = config.WINDOW
        self.dupAcks = 0
        self.setWindow()
        #raise NotImplementedError

    def setWindow(self):
        #window is the smallest of what protocol, receiver, and network allow
        limit = min(config.WINDOW, self.rcWin)
        if self.protocol == "gbn":
            limit = min(limit, int(self.cwnd))
        self.buffer.setLimit(limit)
    
    def traceCwnd(self):
        return int(self.cwnd) if self.protocol == "gbn" else None

    def start(self):
        """Start the network thread.

        That thread is one loop and nothing else. Give the socket a short
        timeout -- a few milliseconds -- so it wakes whether or not a datagram
        arrived, and each time round:

            * if a datagram arrived, validate it and act on it: an ACK marks
              its segment, may advance base, and clears that segment's
              deadline. Task 3 also reads rcvWin off it and calls setLimit.
            * then compare time.monotonic() against the deadlines you kept and
              retransmit whatever has expired, emitting traceTimeout first.

        Do the socket call outside the buffer's Condition, never inside it.
        """
        def network_thread():
            while True:
                try:
                    data, addr = self.sock.recvfrom(65535)
                except socket.timeout:
                    data = None
                except ConnectionResetError:
                    data = None
                except OSError:
                    print("Idle timeout")
                    break
                
                if data is not None:
                    invalid_reason = RDTSegment.validate(data)
                    if invalid_reason == "checksum":
                        segment.traceCorrupt(int.from_bytes(data[4:8], "big"))
                    elif invalid_reason is not None:
                        segment.traceDrop(int.from_bytes(data[4:8], "big"), invalid_reason)
                    else:
                        seg = RDTSegment.unpack(data)
                        self.tries = 0

                        if seg.isAck and seg.isFin:
                            segment.traceRecv(seg, self.buffer.base, self.buffer.next, self.buffer.limit)
                            if self.fin is not None and seg.ackNum == self.fin.seqNum:
                                with self.lock:
                                    self.deadline = None
                                self.buffer.close()
                                break
                        elif seg.isAck:
                            self.rcvWin = seg.rcvWin
                            self.setWindow()
                            segment.traceRecv(seg, self.buffer.base, self.buffer.next, self.buffer.limit)
                            base, nxt = self.buffer.base, self.buffer.next
                            # If n = ackNum is within [base, next), markAcked base through ackNum
                            n = base + (seg.ackNum - base) % segment.space() # convert numAck to logical
                            if segment.inWindow(n, base, nxt-base):
                                with self.lock:
                                    if self.protocol == "gbn":  # gbn -> ack cumulatively
                                        self.dupAcks = 0
                                        if self.cwnd < self.ssthresh:
                                            self.cwnd += 1
                                        else:
                                            self.cwnd += 1 / self.cwnd
                                        self.cwnd = min(self.cwnd, config.WINDOW)
                                        self.setWindow()\
                                            
                                        for i in range(base, n+1):
                                            self.buffer.markAcked(i)
                                        if self.buffer.outstanding(): # Restart timer when base advances and something still outstanding
                                            self.deadline = time.monotonic() + config.RTO_INIT
                                        else: # Stop timer if window empty
                                            self.deadline = None
                                    else:   #sr -> ack individually
                                        self.buffer.get(n).deadline = None
                                        self.buffer.markAcked(n)
                            elif self.protocol == "gbn" and nxt > base and seg.ackNum == segment.mask(base - 1):
                                self.dupAcks += 1
                                if self.dupAcks == DUP_ACK_LIMIT:
                                    self.ssthresh = max(MIN_SSTHRESH, self.cwnd / 2)
                                    self.cwnd = self.ssthresh
                                    self.setWindow()
                                    lost = self.buffer.get(base)
                                    self.sock.sendto(lost.pack(), self.channelAddr)
                                    segment.traceSend(lost, base, nxt, self.buffer.limit, self.traceCwnd())
                                    with self.lock:
                                        self.deadline = time.monotonic() + config.RTO_INIT
                
                base, nxt = self.buffer.base, self.buffer.next
                if self.protocol == "sr":
                    # sr retransmission
                    for i in range(base, nxt):
                        seg = self.buffer.get(i)
                        if seg.deadline and time.monotonic() >= seg.deadline:
                            segment.traceTimeout(seg.seqNum, base, nxt)
                            self.sock.sendto(seg.pack(), self.channelAddr)
                            segment.traceSend(seg, base, nxt, self.buffer.limit)
                            with self.lock:
                                seg.deadline = time.monotonic() + config.RTO_INIT
                            if i == base:
                                #increment one attempt over all segements 
                                self.tries += 1

                with self.lock:
                    deadline = self.deadline
                if deadline is not None and time.monotonic() >= deadline: # if time expired, retransmit [base, next)
                    if base < nxt and self.protocol == "gbn":                    # gnb retransmission
                        self.tries += 1
                        
                        if base < nxt and self.protocol == "gbn":
                            self.tries += 1
                            self.ssthresh = max(MIN_SSTHRESH, self.cwnd / 2)
                            self.cwnd = 1
                            self.dupAcks = 0
                            self.setWindow()
                            segment.traceTimeout(self.buffer.get(base).seqNum, base, nxt)
                        
                        segment.traceTimeout(self.buffer.get(base).seqNum, base, nxt)
                        for i in range(base, nxt):
                            self.sock.sendto(self.buffer.get(i).pack(), self.channelAddr) # retransmit
                            segment.traceSend(self.buffer.get(i), base, nxt, self.buffer.limit, self.traceCwnd())
                        with self.lock:
                            self.deadline = time.monotonic() + config.RTO_INIT
                    elif self.fin is not None:
                        self.tries += 1
                        segment.traceTimeout(self.fin.seqNum, base, nxt, self.traceCwnd())
                        self.sock.sendto(self.fin.pack(), self.channelAddr)
                        segment.traceSend(self.fin, base, nxt, self.buffer.limit, self.traceCwnd())
                        with self.lock:
                            self.deadline = time.monotonic() + config.RTO_INIT
                    else:
                        #nothing to resend -> stop timer
                        with self.lock:
                            if not self.buffer.outstanding():
                                self.deadline = None
                
                # Count limited amount of attempts before close              
                if self.tries > MAX_TRIES:
                    self.failed = "no reply from the receiver"
                    self.buffer.close()
                    break

        self.sock.settimeout(0.005)
        self.thread = threading.Thread(target=network_thread)
        self.thread.start()
        #raise NotImplementedError

    def send(self, payload):
        """Hand one segment's worth of data to the protocol.

        Blocks while the window is full, and returns True once the segment has
        been accepted for transmission, or False if the transfer has failed.

        One exception to blocking: if the receiver has advertised a window of
        zero and nothing is outstanding, no acknowledgement will ever arrive to
        reopen it, because there is nothing left to acknowledge. After
        config.PERSIST seconds, transmit anyway.
        """

        seg = RDTSegment(
            seqNum=segment.mask(self.buffer.next),
            payload=payload
        )

        accepted = self.buffer.putNext(seg, timeout=config.PERSIST)
        while not accepted:
            if self.buffer.closed:
                return False
            if self.buffer.outstanding() == 0:
                #no ACK is coming -> probe
                accepted = self.buffer.putNext(seg, force=True)
            else:
                #no ACK or timeout still pending
                accepted = self.buffer.putNext(seg, timeout=config.PERSIST) 

        base, nxt, win = self.buffer.base, self.buffer.next, self.buffer.limit
        self.sock.sendto(seg.pack(), self.channelAddr)
        segment.traceSend(seg, base, nxt, win, self.traceCwnd())

        with self.lock:
            if self.protocol == "sr":    # sr
                seg.deadline = time.monotonic() + config.RTO_INIT
            elif self.deadline is None:   # gnb
                self.deadline = time.monotonic() + config.RTO_INIT
        return True
        
        #raise NotImplementedError

    def close(self):
        """Wait for every segment to be acknowledged, then take the connection
        down: send a FIN, retransmit it if it is lost, and return True once it
        has been acknowledged. Return False if the connection could not be
        closed. Must return within a bounded time in either case.
        """
        with self.buffer.cv:
            self.buffer.cv.wait_for(
                lambda: self.buffer.base == self.buffer.next or self.buffer.closed)
        if self.buffer.closed:
            return False

        fin = RDTSegment(seqNum=segment.mask(self.buffer.next), flags=segment.FLAG_FIN)
        with self.lock:
            self.fin = fin
            self.deadline = time.monotonic() + config.RTO_INIT
        self.sock.sendto(fin.pack(), self.channelAddr)
        segment.traceSend(fin, self.buffer.base, self.buffer.next, self.buffer.limit, self.traceCwnd())

        with self.buffer.cv:
            self.buffer.cv.wait_for(lambda: self.buffer.closed)
        return self.failed is None        
        #raise NotImplementedError


# ============================================================================
# GIVEN - do not modify anything below this line.
#
# Argument parsing, socket setup and the reading of the input file. The grading
# script invokes exactly these options, and none of this is what the project is
# teaching, so it is handed to you rather than assigned.
# ============================================================================

def parseArgs(argv):
    ap = argparse.ArgumentParser(description="CMPT 371 Project 3 - RDT sender")
    ap.add_argument("--channel", type=int, required=True,
                    help="the port channel.py printed for the sender side")
    ap.add_argument("--in", dest="inPath", required=True, help="file to send")
    ap.add_argument("--protocol", default="gbn", choices=("gbn", "sr"))
    ap.add_argument("--trace", default=None, help="write the event log here")
    return ap.parse_args(argv)


def openSocket():
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind((config.HOST, 0))
    # A generous receive buffer: a burst of acknowledgements that arrives while
    # this program is busy elsewhere is otherwise dropped by the operating
    # system, and looks exactly like loss the channel never injected.
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4 * 1024 * 1024)
    return sock


def main(argv=None):
    args = parseArgs(argv if argv is not None else sys.argv[1:])
    if (not isinstance(segment.SEED, int) or isinstance(segment.SEED, bool)
            or segment.SEED <= 0):
        sys.exit("set SEED at the top of segment.py to your Canvas group number")
    segment.traceOpen(args.trace)

    data = open(args.inPath, "rb").read()
    sock = openSocket()
    sender = Sender(sock, (config.HOST, args.channel), args.protocol)
    sender.start()
    for i in range(0, len(data), config.MSS):
        if not sender.send(data[i:i + config.MSS]):
            break
    try:
        ok = sender.close()
    except NotImplementedError:
        # Graceful teardown is task 4. Until it is written, give the last window
        # time to be acknowledged and then exit cleanly, so that the tasks
        # before it are still graded on the bytes that arrived rather than on
        # how the connection ended. This costs two seconds and nothing else.
        time.sleep(2.0)
        ok = True
    sock.close()
    if not ok:
        print("transfer failed: %s" % (getattr(sender, "failed", None) or "unknown"),
              file=sys.stderr)
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()