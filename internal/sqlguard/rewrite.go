package sqlguard

import (
	"errors"
	"fmt"
	"strings"

	"github.com/multigres/multigres/go/common/parser/ast"
)

type sendable struct {
	text            string
	tree, rewritten ast.Stmt
}

func sendableForm(sql string) (*sendable, error) {
	tree, err := parseOne(sql)
	if err != nil {
		return nil, err
	}
	meaning := grouping(tree)
	rewritten, err := parseOne(tree.SqlString())
	if err == nil && grouping(rewritten) == meaning {
		return &sendable{text: sql, tree: tree, rewritten: rewritten}, nil
	}
	form, err := parenthesizedForm(tree, meaning)
	if err != nil {
		return nil, fmt.Errorf("the Multigres gateway sends some statements rewritten from their parse tree, and this one would not keep its meaning, even with parentheses added: %w", err)
	}
	return form, nil
}

func parenthesizedForm(tree ast.Stmt, meaning string) (*sendable, error) {
	text := withParentheses(tree)
	sent, err := parseOne(text)
	if err != nil {
		return nil, err
	}
	rewritten, err := parseOne(sent.SqlString())
	if err != nil {
		return nil, err
	}
	if grouping(sent) != meaning || grouping(rewritten) != meaning {
		return nil, errors.New("its rewritten form reads back differently")
	}
	return &sendable{text: text, tree: sent, rewritten: rewritten}, nil
}

func withParentheses(tree ast.Stmt) string {
	return ast.Rewrite(ast.CloneNode(tree), nil, func(cursor *ast.Cursor) bool {
		if _, inside := cursor.Parent().(*ast.ParenExpr); !inside && isRegroupable(cursor) && !isInfix(cursor.Node()) {
			cursor.Replace(ast.NewParenExpr(cursor.Node(), 0))
		}
		return true
	}).SqlString()
}

func isInfix(node ast.Node) bool {
	switch node := node.(type) {
	case *ast.BoolExpr:
		return node.Boolop != ast.NOT_EXPR
	case *ast.A_Expr:
		return node.Lexpr != nil
	}
	return false
}

type numberedPart struct{ *ast.ColumnRef }

func grouping(tree ast.Stmt) string {
	var parts strings.Builder
	count := 0
	rest := ast.Rewrite(ast.CloneNode(tree), nil, func(cursor *ast.Cursor) bool {
		if paren, ok := cursor.Node().(*ast.ParenExpr); ok {
			if part, ok := paren.Expr.(numberedPart); ok {
				cursor.Replace(part)
			}
			return true
		}
		if isRegroupable(cursor) {
			parts.WriteString(cursor.Node().SqlString() + "\n")
			cursor.Replace(numberedPart{ast.NewColumnRef(ast.NewString(fmt.Sprintf("#%d", count)))})
			count++
		}
		return true
	})
	return parts.String() + rest.SqlString()
}

func isRegroupable(cursor *ast.Cursor) bool {
	switch node := cursor.Node().(type) {
	case *ast.BoolExpr, *ast.JsonIsPredicate:
		return true
	case *ast.CollateClause:
		return node.Arg != nil
	case *ast.A_Expr:
		switch cursor.Parent().(type) {
		case *ast.AlterMigrationStmt, *ast.DropMigrationStmt:
			return false
		}
		return true
	case *ast.A_Const:
		switch cursor.Parent().(type) {
		case *ast.A_Expr, *ast.ParenExpr:
			return strings.HasPrefix(node.SqlString(), "-")
		}
	}
	return false
}
