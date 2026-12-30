package sqlguard

import (
	"errors"
	"fmt"
	"strings"

	"github.com/multigres/multigres/go/common/parser"
	"github.com/multigres/multigres/go/common/parser/ast"
)

const maxSearchedBytes = 20_000_000

type sendable struct {
	text            string
	tree, rewritten ast.Stmt
}

func sendableForm(sql string) (*sendable, error) {
	tree, err := parseOne(sql)
	if err != nil {
		return nil, err
	}
	if !mayBeRewritten(tree) {
		return &sendable{text: sql, tree: tree, rewritten: tree}, nil
	}
	operators, rest := grouping(tree)
	form, err := keptByRewriting(sql, tree, operators)
	if err == nil {
		return form, nil
	}
	if form := parenthesizedForm(sql, operators, rest); form != nil {
		return form, nil
	}
	return nil, fmt.Errorf("the Multigres gateway sends some statements rewritten from their parse tree, and this one would not keep its meaning: %w. The server looked for a place where parentheses prevent it and found none within its limit. If the statement has a NOT, COLLATE or IS JSON expression or an operator right after another one, put that expression in parentheses", err)
}

func mayBeRewritten(tree ast.Stmt) bool {
	switch tree.(type) {
	case *ast.SelectStmt, *ast.InsertStmt, *ast.UpdateStmt, *ast.DeleteStmt, *ast.MergeStmt, *ast.CreateTableAsStmt, *ast.ExplainStmt:
		return true
	}
	return false
}

func keptByRewriting(text string, tree ast.Stmt, operators string) (*sendable, error) {
	rewritten, err := parseOne(tree.SqlString())
	if err != nil {
		return nil, err
	}
	if again, _ := grouping(rewritten); again != operators {
		return nil, errors.New("its operators would apply to different operands")
	}
	return &sendable{text: text, tree: tree, rewritten: rewritten}, nil
}

func parenthesizedForm(sql, operators, rest string) *sendable {
	statement := splitTokens(sql)
	searched := 0
	for anchor := 0; anchor < len(statement.tokens); anchor++ {
		if !statement.mayRegroup(anchor) {
			continue
		}
		for first, last := range statement.spansAround(anchor) {
			if searched += len(statement.sql); searched > maxSearchedBytes {
				return nil
			}
			text := statement.withParentheses(first, last)
			tree, err := parseOne(text)
			if err != nil {
				continue
			}
			if nowOperators, nowRest := grouping(tree); nowOperators != operators || nowRest != rest {
				continue
			}
			if form, err := keptByRewriting(text, tree, operators); err == nil {
				return form
			}
			statement = splitTokens(text)
			anchor++
			break
		}
	}
	return nil
}

type numberedPart struct{ *ast.ColumnRef }

func grouping(tree ast.Stmt) (operators, rest string) {
	var parts strings.Builder
	count := 0
	left := ast.Rewrite(ast.CloneNode(tree), nil, func(cursor *ast.Cursor) bool {
		if paren, ok := cursor.Node().(*ast.ParenExpr); ok {
			if part, ok := paren.Expr.(numberedPart); ok {
				cursor.Replace(part)
			}
			return true
		}
		if isOperator(cursor) {
			parts.WriteString(cursor.Node().SqlString() + "\n")
			cursor.Replace(numberedPart{ast.NewColumnRef(ast.NewString(fmt.Sprintf("#%d", count)))})
			count++
		}
		return true
	})
	return parts.String(), left.SqlString()
}

func isOperator(cursor *ast.Cursor) bool {
	switch node := cursor.Node().(type) {
	case *ast.A_Expr, *ast.BoolExpr, *ast.JsonIsPredicate:
		return true
	case *ast.CollateClause:
		return node.Arg != nil
	case *ast.A_Const:
		switch cursor.Parent().(type) {
		case *ast.A_Expr, *ast.ParenExpr:
			return strings.HasPrefix(node.SqlString(), "-")
		}
	}
	return false
}

type splitStatement struct {
	sql     string
	tokens  []*parser.Token
	partner map[int]int
}

func splitTokens(sql string) *splitStatement {
	statement := &splitStatement{sql: sql, partner: map[int]int{}}
	lexer := parser.NewLexer(sql)
	var open []int
	for token := lexer.NextToken(); token.Type != parser.EOF && token.Type != parser.INVALID; token = lexer.NextToken() {
		here := len(statement.tokens)
		statement.tokens = append(statement.tokens, token)
		switch {
		case isOpening(token):
			open = append(open, here)
		case isClosing(token) && len(open) > 0:
			start := open[len(open)-1]
			open = open[:len(open)-1]
			statement.partner[start], statement.partner[here] = here, start
		}
	}
	return statement
}

func (s *splitStatement) mayRegroup(at int) bool {
	switch s.tokens[at].Type {
	case parser.NOT:
		return at+1 == len(s.tokens) || s.tokens[at+1].Type != parser.NULL_P
	case parser.NOT_LA, parser.COLLATE:
		return true
	case parser.JSON:
		return at > 0 && s.tokens[at-1].Type == parser.IS
	}
	return at > 0 && canPrecedeItsOperand(s.tokens[at]) && canPrecedeItsOperand(s.tokens[at-1])
}

func (s *splitStatement) spansAround(anchor int) func(yield func(first, last int) bool) {
	return func(yield func(first, last int) bool) {
		firsts, lasts := []int{anchor}, []int{anchor}
		for steps := 1; ; steps++ {
			if first := firsts[len(firsts)-1] - 1; first >= 0 && !isOpening(s.tokens[first]) {
				firsts = append(firsts, s.otherEnd(first))
			}
			if last := lasts[len(lasts)-1] + 1; last < len(s.tokens) && !isClosing(s.tokens[last]) {
				lasts = append(lasts, s.otherEnd(last))
			}
			if steps > len(firsts)+len(lasts)-2 {
				return
			}
			for back := max(0, steps-len(lasts)+1); back <= steps && back < len(firsts); back++ {
				if !yield(firsts[back], lasts[steps-back]) {
					return
				}
			}
		}
	}
}

func (s *splitStatement) otherEnd(at int) int {
	if partner, ok := s.partner[at]; ok {
		return partner
	}
	return at
}

func (s *splitStatement) withParentheses(first, last int) string {
	start, end := s.tokens[first].Position, s.tokens[last].Position+len(s.tokens[last].Text)
	return s.sql[:start] + "(" + s.sql[start:end] + ")" + s.sql[end:]
}

func isOpening(token *parser.Token) bool { return token.Text == "(" || token.Text == "[" }

func isClosing(token *parser.Token) bool { return token.Text == ")" || token.Text == "]" }

func canPrecedeItsOperand(token *parser.Token) bool {
	return token.Type == parser.Op || token.Text == "+" || token.Text == "-"
}
