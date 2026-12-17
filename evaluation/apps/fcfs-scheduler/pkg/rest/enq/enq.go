package enq

type Enqueuer interface{ Enqueue(b []byte) bool }

type ChanEnq struct{ ch chan<- []byte }
func NewEnqueuer(ch chan<- []byte) *ChanEnq { return &ChanEnq{ch} }
func (e *ChanEnq) Enqueue(b []byte) bool {
	select { case e.ch <- b: return true; default: return false }
}

